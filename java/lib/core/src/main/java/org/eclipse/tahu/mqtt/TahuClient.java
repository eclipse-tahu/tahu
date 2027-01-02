/********************************************************************************
 * Copyright (c) 2022-2023 Cirrus Link Solutions and others
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0.
 *
 * SPDX-License-Identifier: EPL-2.0
 *
 * Contributors:
 *   Cirrus Link Solutions - initial implementation
 ********************************************************************************/

package org.eclipse.tahu.mqtt;

import java.net.URI;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.SortedMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttActionListener;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.MqttSecurityException;
import org.eclipse.paho.client.mqttv3.util.Debug;
import org.eclipse.tahu.exception.TahuErrorCode;
import org.eclipse.tahu.exception.TahuException;
import org.eclipse.tahu.message.model.StatePayload;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * An Custom MQTT client.
 */
public class TahuClient implements MqttCallbackExtended {

	private static Logger logger = LoggerFactory.getLogger(TahuClient.class.getName());

	private static final long DEFAULT_CONNECT_RETRY_INTERVAL = 1000;
	private static final long DEFAULT_CONNECT_MONITOR_INTERVAL = 10000;
	private static final long DEFAULT_CONNECT_ATTEMPT_TIMEOUT = 30000;
	private static final int DEFAULT_PUBLISH_BUFFER_CAPACITY = 10000;
	/*
	 * The second bound on the publish buffer, in bytes of payload.
	 *
	 * A count alone does not bound heap, which is the dimension that OOMs: payloads are held by reference and are
	 * whatever the caller passes, so 10,000 messages is 10,000 x an unknown. Measured, 100 x 1MB QoS 1 publishes were
	 * admitted without complaint and retained ~200MB.
	 *
	 * Deliberately a fixed default rather than a fraction of Runtime.maxMemory(): a heap-relative bound behaves
	 * differently on a laptop and on a gateway, so the same traffic would be accepted in one place and rejected in
	 * the other, and a support case would not reproduce. 128MB is small against any heap a broker-facing JVM runs
	 * with, and large enough that only genuinely large payloads under a sustained stall reach it.
	 */
	private static final long DEFAULT_PUBLISH_BUFFER_BYTE_CAPACITY = 128L * 1024 * 1024;
	private static final long PUBLISH_BUFFER_POLL_INTERVAL = 250;
	/*
	 * The retry budget for a buffered publish that fails to send, as a window of wall clock rather than a count of
	 * attempts. The failures worth retrying - REASON_CODE_MAX_INFLIGHT when Tahu's permit count has drifted above
	 * Paho's window, REASON_CODE_CLIENT_NOT_CONNECTED across a brief drop - are transient and clear on their own, so
	 * the budget only means anything if it spans time. An attempt count alone did not: nothing on the failure path
	 * delays, so three attempts were consumed in about two milliseconds and a blip destroyed the message.
	 *
	 * The window is deliberately short, because it is calibrated to a race and not to an outage. 32202 is thrown when
	 * Tahu's permit count is ahead of Paho's actualInFlight, and the two go back into step as soon as Paho finishes
	 * the acknowledgement it is already processing - microseconds, not seconds. Where the drift is structural rather
	 * than a race the condition never clears on its own, and where the client is simply not connected the drain's own
	 * isConnected() check handles it on the next pass; in neither case does a longer window help, it only holds up
	 * everything else in the buffer, because the backoff sleeps the drain thread. At 500ms a message gets three
	 * attempts spread over roughly 750ms of wall clock.
	 *
	 * MAX_BUFFERED_PUBLISH_ATTEMPTS and MAX_BUFFERED_PUBLISH_RETRY_DELAY cannot bind at these values, and that is
	 * worth saying plainly rather than leaving a reader to work out why the attempt count never appears in a log.
	 * The delay is min(POLL_INTERVAL * attempts, RETRY_DELAY), so the third failure always lands past a 500ms
	 * window: attempts stop at 3, and reaching 10 of them would take 4250ms of backoff. They are kept because they
	 * are the bounds that start to matter the moment the window or the backoff step is retuned - a shorter step
	 * fits more attempts into the window, and the cap is what stops the last of them waiting longer than the window
	 * itself. The window is what decides today.
	 */
	private static final long MAX_BUFFERED_PUBLISH_RETRY_WINDOW = 500;
	private static final int MAX_BUFFERED_PUBLISH_ATTEMPTS = 10;
	private static final long MAX_BUFFERED_PUBLISH_RETRY_DELAY = 500;

	/* How often the start of buffering may be logged at WARN - see lastBufferingWarnTime. */
	private static final long BUFFERING_WARN_INTERVAL = 30000;

	/*
	 * How long publishBirthMessage() will wait for backpressure to clear before it gives up on the session, and how
	 * often it looks. An exhausted window or a queued message is the ordinary condition the publish buffer exists to
	 * absorb and it clears on the next acknowledgement, so refusing immediately tore sessions down over a blip.
	 *
	 * The poll is deliberately fine grained. The wait runs on the BIRTH recovery worker with clientLock released, so
	 * the interval is not about lock hold time; it is about how quickly a blip that has already cleared is noticed,
	 * since the whole budget is spent before the session is given up on.
	 */
	private static final long BIRTH_BACKPRESSURE_WAIT = 500;
	private static final long BIRTH_BACKPRESSURE_POLL = 50;

	/*
	 * How long disconnect() will wait for the publish buffer to drain before publishing the LWT. Short on purpose:
	 * disconnect() runs per client, so a transmitter backed by a pool pays this serially, and it only elapses when
	 * the MQTT server is genuinely stuck. At 2 seconds a three client pool adds at most 6 seconds to a module stop.
	 */
	private static final long LWT_DRAIN_TIMEOUT = 2000;

	/*
	 * The pre-LWT flush polls on its own interval, not PUBLISH_BUFFER_POLL_INTERVAL, which the drain's retry ladder
	 * also uses. At 250ms a 600ms no-progress window was really 750ms - the first poll at or past it - so the
	 * threshold could not mean what it said and the effective budget was 750ms of a nominal 2000ms.
	 */
	private static final long DRAIN_WAIT_POLL = 50;

	/*
	 * How long the flush tolerates seeing no change before giving up, as a fraction of its own budget rather than a
	 * fixed figure. The buffer drains in steps - a permit returns, depth falls - so an interval with neither moving
	 * means nothing is servicing it, whichever thread waits and whatever lock is in the way. Half the budget keeps
	 * it well clear of an acknowledgement round trip on a slow server, which is the case this must not mistake for
	 * a stalled one, while still recovering the other half when nothing is coming.
	 */
	private static final long DRAIN_NO_PROGRESS_FRACTION = 2;
	private static final long DRAIN_NO_PROGRESS_FLOOR = 500;

	private Thread connectRunnableThread;
	private ConnectRunnable connectRunnable;
	private long connectRetryInterval;
	private long connectAttemptTimeout;

	/*
	 * Tracks the state of the connection attempts.
	 */
	private ConnectingState state = new ConnectingState();

	/*
	 * birth/death properties
	 */
	private boolean useSparkplugStatePayload;
	private Long lastStateDeathPayloadTimestamp;
	private String birthTopic;
	private byte[] birthPayload;
	private boolean birthRetain;
	private String lwtTopic;
	private byte[] lwtPayload;
	private int lwtQoS;
	private boolean lwtRetain;
	private IMqttDeliveryToken lwtDeliveryToken;
	private Object lwtDeliveryLock = new Object();

	/*
	 * The Asynchronous MQTT Client and MQTTConnectOptions
	 */
	private volatile TahuMqttAsyncClient client = null;

	/*
	 * The last message handed to the MQTT client, with the session it was handed to. Only syncWithServer() reads it,
	 * to wait for what the MQTT client still has queued. Written without a lock by every publisher, so with several
	 * publishing at once it is one of their last messages and not necessarily the last one queued.
	 */
	private volatile PublishedMessage lastPublished;

	private static final long SYNC_BUFFER_POLL_MILLIS = 10;

	private static final class PublishedMessage {

		private final TahuMqttAsyncClient session;
		private final IMqttDeliveryToken token;

		private PublishedMessage(TahuMqttAsyncClient session, IMqttDeliveryToken token) {
			this.session = session;
			this.token = token;
		}
	}
	MqttConnectOptions connectOptions = null;

	/*
	 * Other standard MQTT parameters.
	 */
	private final MqttServerUrl mqttServerUrl;
	private final MqttServerName mqttServerName;
	private final MqttClientId clientId;
	private String username;
	private String password;
	private final boolean cleanSession;
	private final int keepAlive;

	/*
	 * The callback client
	 */
	private ClientCallback callback;

	/*
	 * Given the messages above QoS 0 that a connection left unacknowledged, or null to leave them lost as before.
	 * Messages are noted only while this is set, so a client without one pays nothing for it.
	 */
	private volatile UnacknowledgedPublishCallback unacknowledgedPublishCallback;

	/**
	 * A list of topics the client has subscribed on
	 */
	private final SortedMap<String, Integer> subscriptions = new ConcurrentSkipListMap<>();

	/*
	 * Odds/ends
	 */
	/*
	 * Volatile because the deferred connect below reads it as a shutting-down signal, and the write comes from an
	 * application thread holding no lock - HostApplication.shutdown() sets it false and then disconnects. Without
	 * that edge the guard can read a stale true indefinitely, which is precisely the case it exists to refuse.
	 */
	private volatile boolean autoReconnect;
	private RandomStartupDelay randomStartupDelay;

	/*
	 * The maximum number of in-flight (pending) messages for the client to store. If this maximum is, publishes will
	 * fail with and INTERNAL_ERROR: Caused by: org.eclipse.paho.client.mqttv3.MqttException: Too many publishes in
	 * progress
	 */
	private int maxInFlightMessages = 32768;

	/*
	 * Extra slots in Paho's in-flight window, beyond maxInFlightMessages, that only QoS 0 can ever use.
	 *
	 * Paho checks its window on every PUBLISH, whatever the QoS - ClientState.send() throws REASON_CODE_MAX_INFLIGHT
	 * ("Too many publishes in progress") once its in-flight count reaches the limit, before it looks at the QoS. A
	 * QoS 0 message counts until it is written to the socket. The semaphore already caps QoS > 0 at
	 * maxInFlightMessages, so with the two windows the same size, every unacknowledged QoS > 0 message also closed
	 * the door on QoS 0. That made the QoS 0 LWT fallback in publishLwtWithFallback() fail in exactly the state it
	 * exists for - an exhausted window - and refused ordinary QoS 0 data whenever QoS > 0 traffic on the same client
	 * was backed up.
	 *
	 * Paho counts a message from when its single sender thread takes it to write (ClientState.get()), and a QoS 0
	 * message only until that write completes (notifySent()). One sender thread means at most one QoS 0 is counted at
	 * a time, so the count peaks at maxInFlightMessages + 1 and the reserve is headroom for send()'s check, not
	 * capacity: the next QoS 0 must not be refused while the current one is being written. Queued messages are not
	 * counted. If the socket stops accepting writes, the sender blocks on the one it holds and the QoS 0 LWT is
	 * still accepted, but never written; it counts as downgraded, so detachSession() withholds the DISCONNECT and
	 * the MQTT server publishes the Will.
	 *
	 * The reserve is open to all QoS 0, not only the LWT. While the socket stops accepting writes, every QoS 0
	 * publish is therefore accepted into Paho's queue (ClientState.pendingMessages), which nothing counts or bounds,
	 * until keepalive drops the connection and the queue is discarded. That was already so whenever the QoS > 0
	 * window had room; the reserve extends it to a full QoS > 0 window. Keeping the reserve for the LWT alone would
	 * mean refusing QoS 0 data whenever acknowledgements are merely slow.
	 */
	private static final int QOS0_INFLIGHT_HEADROOM = 64;

	/*
	 * The maximum number of topics per individual subscribe message.
	 */
	private int maxTopicsPerSubscribe = 256;

	/*
	 * The maximum number of messages held in the FIFO publish buffer.
	 *
	 * The buffer MUST stay bounded. An unbounded one only moves the failure from thread exhaustion to heap exhaustion
	 * under a sustained server stall. At capacity the newest publish is rejected with a TahuException so the caller can
	 * fall back to its own store-and-forward rather than lose the message silently.
	 */
	private volatile int publishBufferCapacity = DEFAULT_PUBLISH_BUFFER_CAPACITY;

	/*
	 * The same bound expressed in bytes of buffered payload - see DEFAULT_PUBLISH_BUFFER_BYTE_CAPACITY. Whichever
	 * bound is reached first rejects the publish, and a single payload larger than the whole budget is rejected
	 * outright so one oversized message cannot occupy the buffer alone.
	 */
	private volatile long publishBufferByteCapacity = DEFAULT_PUBLISH_BUFFER_BYTE_CAPACITY;

	/*
	 * The FIFO publish buffer, the lock guarding both it and publish ordering, and the thread that drains it.
	 *
	 * publishOrderLock guards the decision "publish now or queue" so that, in normal operation, no message
	 * overtakes one already queued.
	 *
	 * KNOWN GAP, accepted deliberately: when a buffered send fails, the lock is released between the failed publish and
	 * the requeueOrDrop() that puts the message back at the head, so a concurrent publisher can see an empty buffer and
	 * go inline ahead of it. Ordering is therefore best effort, not guaranteed. This is accepted rather than fixed
	 * because MQTT provides no ordering guarantee across an in-flight window greater than one anyway, and the callers
	 * that care about sequence - Sparkplug NDATA/DDATA - publish at QoS 0 and never enter this buffer.
	 *
	 * Lock order is always publishOrderLock -> messageLock; deliveryComplete() takes messageLock only, so there is no
	 * cycle and permits can always be returned.
	 */
	private final Object publishOrderLock = new Object();
	private final Deque<BufferedPublish> publishBuffer = new ArrayDeque<>();

	/*
	 * Running total of the payload bytes in publishBuffer, guarded by publishOrderLock like the buffer itself.
	 *
	 * Maintained ONLY by bufferAddLast, bufferAddFirst, bufferRemoveFirst and bufferClear below - nothing else may
	 * touch publishBuffer directly. A sum that drifts from the deque is the same class of defect as a permit drifting
	 * above Paho's window: it does not fail where it happened, it fails later, as a client that refuses everything
	 * against a buffer that looks empty. The requeue path is where that would start, since a failed send removes an
	 * entry from the head and puts it back.
	 */
	private long publishBufferBytes;
	/*
	 * Cumulative count of publishes rejected because the buffer was full. Guarded by publishOrderLock like the
	 * buffer itself. Never reset while the client lives - it is a lifetime counter, not a gauge, so a consumer
	 * can see that loss happened even if the buffer has since drained.
	 */
	private long publishBufferRejectedMessageCount;

	/*
	 * Counted separately from publishBufferRejectedMessageCount, because the two mean different things to whoever is
	 * looking at them. A rejection is a refusal at the door: publish() threw, so the caller knows and can store the
	 * message itself. A discard is a message this client accepted - publish() returned null, meaning queued rather
	 * than lost - and then threw away. Only the second is a loss the caller could not see coming.
	 */
	private long publishBufferDiscardedMessageCount;

	/*
	 * When the last "buffering has started" warning was logged, so a client that oscillates between empty and one
	 * queued message does not log a line per publish. At a publish rate that balances against the acknowledgement
	 * rate that is exactly what happens, and the warning is worth keeping - it is where an operator sees that
	 * backpressure began - but not at one line per message. Guarded by publishOrderLock like the rest.
	 */
	private long lastBufferingWarnTime;

	/*
	 * Messages discarded from the publish buffer that are owed to the UnacknowledgedPublishCallback, oldest first.
	 * A discard happens under publishOrderLock, and often under clientLock too, where the application's callback
	 * must not be called - so the messages wait here for handBackUnacknowledged(). Guarded by publishOrderLock.
	 */
	private final List<UnacknowledgedPublish> discardedToHandBack = new ArrayList<>();

	/*
	 * How many times handBackUnacknowledged() has emptied discardedToHandBack. A drain notes it when it is retired,
	 * and can tell from it later whether the teardown that retired it has handed back yet. Guarded by
	 * publishOrderLock.
	 */
	private long handBackRuns;

	/*
	 * Held while messages are taken and given to the UnacknowledgedPublishCallback, so two sessions ending at once
	 * neither call it on two threads nor give it newer messages ahead of older ones. Never taken while holding
	 * clientLock, publishOrderLock or messageLock; publishOrderLock is taken inside it.
	 */
	private final Object handBackLock = new Object();

	private PublishBufferDrain publishBufferDrain;
	private Thread publishBufferDrainThread;

	/*
	 * The Paho client the running drain was started for, guarded by publishOrderLock. connectionLost() stops the
	 * drain only when the lost session is this one - a late callback from an older session must never stop the drain
	 * a newer session is relying on. Null until the session's client exists, and whenever no drain is running.
	 */
	private TahuMqttAsyncClient publishBufferDrainSession;

	/*
	 * The Paho client a ConnectRunnable retry loop is still connecting, or null when no loop is running. The loop
	 * reconnects that same client after a loss - it builds no new one - so a loss reported while it runs must leave
	 * the drain alone: nothing else would start one, and every publish the reconnected session buffered would be
	 * refused until the next connect(). The loop stops the drain itself if the session is not connected when it exits.
	 */
	private volatile TahuMqttAsyncClient retryLoopSession;

	/*
	 * Retrying or escalating a BIRTH must not happen on the thread that delivers the acknowledgements it is waiting
	 * for. Paho dispatches deliveryComplete(), messageArrived() and connectComplete() from a single callback thread,
	 * and two of the three routes into publishBirthMessage() arrive on it - so a wait taken there blocks the only
	 * thread that could satisfy it, and a teardown taken there re-enters connect() from inside connectComplete().
	 */
	private Thread birthRecoveryThread;

	/*
	 * A connect refused because a teardown held the gate.
	 *
	 * Read and written under clientLock, together with the gate itself. Testing the gate and recording the intent as
	 * separate steps is the same lost update the flag exists to prevent: a teardown can release between them, find
	 * nothing pending, and leave the caller having recorded an intent nobody will act on.
	 *
	 * The intent is the whole of the state. There is deliberately no handle on the worker that replays it: a worker
	 * past the gate is running a connect that cannot be cancelled from outside - connect() never tests the interrupt
	 * flag - so holding a handle only offers the interrupt, which cancels nothing and breaks the timed waits the
	 * teardown inside that connect depends on.
	 */
	private boolean deferredConnectPending;
	private TahuMqttAsyncClient birthRecoverySession;

	private Date connectTime;
	private Date disconnectTime;
	private Date onlineDate;
	private Date offlineDate;
	private double totalUptime;
	private double totalDowntime;
	private int connectionCount = 0; // # of Edge Nodes connected to this MQTT Client's Broker
	private boolean doLatencyCheck = false;
	private long numMesgsArrived = 0;
	private long lastNumMesgsArrived = 0;

	/*
	 * Read by publish() to tell an interrupt that is part of an intentional disconnect from one that has silently
	 * dropped a message, so it is written and read from different threads.
	 */
	/*
	 * How many teardowns are in flight, not whether one is. A plain boolean has no owner: a second teardown - or one
	 * that returns early having claimed nothing - clears it while the first is still closing its Paho client, which
	 * reopens every guard that reads it for exactly the window they exist to cover. Reads true until the last
	 * teardown has finished its close.
	 */
	private final AtomicInteger teardownsInFlight = new AtomicInteger();

	/*
	 * Set by publishLwt() so disconnect() can tell whether the death certificate actually reached the MQTT client.
	 * False means no acknowledged LWT was published - every attempt failed, or it went out downgraded to QoS 0 - and
	 * the only remaining way to get one published is to let the MQTT server publish the Will, which means NOT sending
	 * a DISCONNECT packet. Covers the latest attempt in the current session, whether the disconnect made it or the
	 * caller did beforehand; reset to true when the session is detached. A failed explicit LWT is not undone by a
	 * later BIRTH in the same session, so that session closes without a DISCONNECT and the Will fires - harmless, as
	 * a death certificate is accurate at the moment of disconnect.
	 */
	private volatile boolean lwtPublishSucceeded = true;

	/*
	 * Whether the last LWT attempt had to fall back to QoS 0. A downgraded death certificate is published but never
	 * acknowledged, so it does not count as success for the purpose of deciding whether to send a clean DISCONNECT -
	 * see publishLwtWithFallback() and the last resort in disconnect().
	 */
	private volatile boolean lwtDowngradedToQos0;

	private Object clientLock = new Object();
	private ConnectionMonitorThread connectionMonitorThread;

	private boolean trackFirstConnection = false;
	private boolean firstConnection = true;
	private boolean resubscribed = false;

	// Whether or not the BIRTH should be published on connect and controls the STATE of the client
	private boolean onlineState;

	/*
	 * The BIRTH is withheld until every re-subscribe made in connectComplete() has been granted. A Host Application's
	 * ONLINE STATE tells Edge Nodes it can receive their data - Transmission flushes its store and forward history on
	 * it - so announcing a session whose subscriptions the MQTT Server is about to deny, and which is then forcibly
	 * disconnected, loses that history. See IMM-5498.
	 *
	 * A generation rather than a flag or a session identity. Paho's automatic reconnect reuses the same client object,
	 * so identity cannot tell one connection from the next, and a late SUBACK from an earlier connection must not
	 * confirm the current one. Bumped at the top of every connectComplete(), and again whenever the connection is
	 * lost, torn down or written off, so a connection that is gone - or one not yet set up by connectComplete() - is
	 * never reported as confirmed. Readable without the lock by isSubscriptionsConfirmed().
	 */
	private final AtomicLong connectGeneration = new AtomicLong();
	private volatile long subscriptionsConfirmedGeneration = -1;

	// MQTT 3.1.1 SUBACK return code for a refused subscription. A lower QoS than requested is a grant, not a refusal.
	private static final int SUBACK_FAILURE = 0x80;

	/*
	 * One daemon thread shared by every client for the SUBACK timeouts, rather than a sleeping thread per connect.
	 * Cancelled tasks are removed straight away, so a healthy connect leaves nothing behind, and the thread itself
	 * exits once it has been idle for SUBACK_WATCHDOG_IDLE_MILLIS. A static executor whose thread never exited would
	 * keep this class loader reachable for the life of the JVM: in a host that loads the library per module, such as
	 * an Ignition gateway, every module restart would then retain the previous module's whole heap. See IMM-742.
	 */
	private static final long SUBACK_WATCHDOG_IDLE_MILLIS = 1000L;

	private static final ScheduledThreadPoolExecutor SUBACK_WATCHDOG = createSubAckWatchdogExecutor();

	// The pending SUBACK timeout for the current connection, if any. Written under clientLock.
	private volatile ScheduledFuture<?> subAckWatchdog;

	/*
	 * Whether a subscription the MQTT Server refuses on a live connection cycles that connection, as one refused in
	 * connectComplete() always has. Off by default, so subscribe() keeps returning the granted QoS for the caller to
	 * judge; an application whose subscriptions are all-or-nothing opts in. See IMM-5498.
	 */
	private volatile boolean reconnectOnRefusedSubscription;

	/*
	 * How long connectComplete() waits for its SUBACKs before cycling the connection. A SUBACK that never arrives
	 * would otherwise leave the BIRTH withheld for the life of the connection: connected, never ONLINE, and never
	 * retried. Negative means the default, keepAlive * 2 seconds or 60 seconds when keepAlive is disabled; 0 turns the
	 * timeout off. See IMM-5498.
	 */
	private volatile long subAckTimeoutMillis = -1;

	// volatile: written in connect() under messageLock, but read under publishOrderLock in publishOrBuffer() and
	// with no lock at all by the publish buffer drain thread. Without volatile there is no happens-before edge to
	// those readers, so a reconnect's replacement instance may not be seen promptly.
	private volatile Semaphore semaphore;
	private volatile Set<Integer> lockedMessageSet;
	private final Object messageLock;

	public TahuClient(final MqttClientId clientId, final MqttServerName mqttServerName,
			final MqttServerUrl mqttServerUrl, final String username, final String password, boolean cleanSession,
			int keepAlive, ClientCallback callback, RandomStartupDelay randomStartupDelay, boolean onlineState) {
		this.mqttServerUrl = mqttServerUrl;
		this.mqttServerName = mqttServerName;
		this.clientId = clientId;
		this.username = username;
		this.password = password;
		this.cleanSession = cleanSession;
		this.keepAlive = keepAlive;
		this.callback = callback;
		this.randomStartupDelay = randomStartupDelay;
		this.lwtRetain = false;
		this.birthRetain = false;
		this.autoReconnect = true;
		this.setConnectRetryInterval(DEFAULT_CONNECT_RETRY_INTERVAL);
		this.setConnectAttemptTimeout(DEFAULT_CONNECT_ATTEMPT_TIMEOUT);
		this.renewDisconnectTime();
		this.renewOnlineDate();
		this.renewOfflineDate();
		this.onlineState = onlineState;
		this.messageLock = new Object();
	}

	public TahuClient(final MqttClientId clientId, final MqttServerName mqttServerName,
			final MqttServerUrl mqttServerUrl, String username, String password, boolean cleanSession, int keepAlive,
			ClientCallback callback, RandomStartupDelay randomStartupDelay, boolean useSparkplugStatePayload,
			String birthTopic, byte[] birthPayload, String lwtTopic, byte[] lwtPayload, int lwtQoS,
			boolean onlineState) {
		this(clientId, mqttServerName, mqttServerUrl, username, password, cleanSession, keepAlive, callback,
				randomStartupDelay, onlineState);
		this.setLifecycleProps(useSparkplugStatePayload, birthTopic, birthPayload, false, lwtTopic, lwtPayload, lwtQoS,
				false);
	}

	public TahuClient(final MqttClientId clientId, final MqttServerName mqttServerName,
			final MqttServerUrl mqttServerUrl, String username, String password, boolean cleanSession, int keepAlive,
			ClientCallback callback, RandomStartupDelay randomStartupDelay, boolean onlineState,
			boolean useSparkplugStatePayload, String birthTopic, byte[] birthPayload, boolean birthRetain,
			String lwtTopic, byte[] lwtPayload, int lwtQoS, boolean lwtRetain) {
		this(clientId, mqttServerName, mqttServerUrl, username, password, cleanSession, keepAlive, callback,
				randomStartupDelay, onlineState);
		this.setLifecycleProps(useSparkplugStatePayload, birthTopic, birthPayload, birthRetain, lwtTopic, lwtPayload,
				lwtQoS, lwtRetain);
	}

	/**
	 * Sets the properties relating to client life cycle events such as LWT and Birth topics and payloads.
	 * 
	 * @param birthTopic the topic to publish birth certificates on
	 * @param birthPayload the payload of a birth certificate
	 * @param birthRetain whether to retain birth certificate messages
	 * @param lwtTopic the topic to publish LWT on
	 * @param lwtPayload the payload of an LWT
	 * @param lwtRetain whether to retain LWT messages
	 */
	private void setLifecycleProps(boolean useSparkplugStatePayload, String birthTopic, byte[] birthPayload,
			boolean birthRetain, String lwtTopic, byte[] lwtPayload, int lwtQoS, boolean lwtRetain) {
		this.useSparkplugStatePayload = useSparkplugStatePayload;
		this.birthTopic = birthTopic;
		this.birthPayload = birthPayload;
		this.birthRetain = birthRetain;
		this.lwtTopic = lwtTopic;
		this.lwtPayload = lwtPayload;
		this.lwtQoS = lwtQoS;
		this.lwtRetain = lwtRetain;

	}

	protected MqttConnectOptions getMqttConnectOptions() {
		return connectOptions;
	}

	protected void setMqttConnectOptions(MqttConnectOptions connectOptions) {
		this.connectOptions = connectOptions;
	}

	public int getAvailablePublishPermits() {
		return semaphore != null ? semaphore.availablePermits() : 0;
	}

	public long getNumMesgsArrived() {
		return numMesgsArrived;
	}

	public long getMesgsArrivedDelta() {
		// Returns the number of messages arrived since last called.
		long delta = numMesgsArrived - lastNumMesgsArrived;
		lastNumMesgsArrived = numMesgsArrived;
		return delta;
	}

	public void clearMesgArrivedCount() {
		numMesgsArrived = 0;
		lastNumMesgsArrived = 0;
	}

	/**
	 * Sets the callback given the messages published above QoS 0 that the MQTT Server had not acknowledged when their
	 * connection ended. This client builds a new MQTT client for every connection, so without a callback those
	 * messages are lost on every reconnect, whatever the Clean Session setting.
	 *
	 * Covers the messages the application publishes with {@link #publish(String, byte[], int, boolean)} or
	 * {@link #asyncPublish(String, byte[], int, boolean)}: the ones that reached the MQTT client, and the ones
	 * discarded from the publish buffer, which are then not counted by
	 * {@link #getPublishBufferDiscardedMessageCount()}. Not the BIRTH and LWT messages this client publishes for
	 * itself, which belong to the connection that ended. Only {@link #publish(String, byte[], int, boolean, boolean)}
	 * can leave a single message out: one published with {@link #asyncPublish(String, byte[], int, boolean)} is
	 * always handed back.
	 *
	 * Each noted message keeps its payload referenced until it is acknowledged, up to
	 * {@link #getMaxInflightMessages()} of them.
	 *
	 * With Clean Session off and auto reconnect on, a connection lost while its connect loop is still running is
	 * reconnected on the same MQTT client, which sends its unacknowledged messages again itself. Those are not given
	 * to the callback unless that client is in turn closed with them still unacknowledged.
	 *
	 * @param unacknowledgedPublishCallback the callback, or null for none. Set it before connecting: a message
	 *            published while none is set is never handed back
	 */
	public void setUnacknowledgedPublishCallback(UnacknowledgedPublishCallback unacknowledgedPublishCallback) {
		this.unacknowledgedPublishCallback = unacknowledgedPublishCallback;
	}

	public UnacknowledgedPublishCallback getUnacknowledgedPublishCallback() {
		return unacknowledgedPublishCallback;
	}

	public void setMaxInflightMessages(int max) {
		this.maxInFlightMessages = max;
	}

	/**
	 * The configured in-flight limit: how many QoS 1 and 2 publishes may be unacknowledged at once. This is the limit
	 * to display. The MQTT client is given this plus a reserve for QoS 0 (see {@link #getClientStateDebug()}).
	 *
	 * @return the configured in-flight limit
	 */
	public int getMaxInflightMessages() {
		return this.maxInFlightMessages;
	}

	/*
	 * The window handed to Paho: the publish window plus QOS0_INFLIGHT_HEADROOM, saturating rather than overflowing
	 * for a very large configured window.
	 */
	private int getPahoMaxInflight() {
		return (int) Math.min(Integer.MAX_VALUE, (long) getMaxInflightMessages() + QOS0_INFLIGHT_HEADROOM);
	}

	public void setPublishBufferCapacity(int publishBufferCapacity) {
		this.publishBufferCapacity = publishBufferCapacity;
	}

	public int getPublishBufferCapacity() {
		return this.publishBufferCapacity;
	}

	/**
	 * Sets the second bound on the publish buffer: the total payload bytes it may hold.
	 *
	 * The count bound does not bound heap. Payloads are held by reference and sized by the caller, so a capacity of
	 * 10,000 messages is 10,000 times an unknown - which is the failure this buffer exists to prevent, arrived at
	 * from the other direction. Whichever bound is reached first rejects the publish.
	 *
	 * @param publishBufferByteCapacity total payload bytes the buffer may hold, default 128MB
	 */
	public void setPublishBufferByteCapacity(long publishBufferByteCapacity) {
		this.publishBufferByteCapacity = publishBufferByteCapacity;
	}

	public long getPublishBufferByteCapacity() {
		return this.publishBufferByteCapacity;
	}

	/**
	 * @return the payload bytes currently held in the publish buffer. The companion to
	 *         {@link #getPublishBufferDepth()}, and the one that predicts heap: depth counts messages, which says
	 *         nothing about what they cost to hold.
	 */
	public long getPublishBufferBytes() {
		synchronized (publishOrderLock) {
			return publishBufferBytes;
		}
	}

	public void setDoLatencyCheck(boolean state) {
		doLatencyCheck = state;
	}

	public boolean getDoLatencyCheck() {
		return doLatencyCheck;
	}

	public void clearConnectionCount() {
		connectionCount = 0;
	}

	public void incrementConnectionCount() {
		connectionCount++;
	}

	public int getConnectionCount() {
		return connectionCount;
	}

	public MqttServerUrl getMqttServerUrl() {
		return mqttServerUrl;
	}

	public MqttServerName getMqttServerName() {
		return mqttServerName;
	}

	public MqttClientId getClientId() {
		return clientId;
	}

	public String getUsername() {
		return username;
	}

	public void setUsername(String username) {
		this.username = username;
	}

	public String getPassword() {
		return password;
	}

	public void setPassord(String password) {
		this.password = password;
	}

	public int getKeepAlive() {
		return keepAlive;
	}

	public boolean isCleanSession() {
		return cleanSession;
	}

	public Map<String, Integer> getSubscriptions() {
		return Collections.unmodifiableMap(subscriptions);
	}

	public int getMaxTopicsPerSubscribe() {
		return maxTopicsPerSubscribe;
	}

	public void setMaxTopicsPerSubscribe(int maxTopicsPerSubscribe) {
		this.maxTopicsPerSubscribe = maxTopicsPerSubscribe;
	}

	public ClientCallback getCallback() {
		// If callback is null, return a no-op implementation
		return this.callback != null ? this.callback : new ClientCallback() {
			@Override
			public void shutdown() {
				return;
			}

			@Override
			public void messageArrived(MqttServerName mqttServerName, MqttServerUrl mqttServerUrl,
					MqttClientId clientId, String topic, MqttMessage message) {
			}

			@Override
			public void connectionLost(MqttServerName mqttServerName, MqttServerUrl mqttServerUrl,
					MqttClientId clientId, Throwable cause) {
			}

			@Override
			public void connectComplete(boolean reconnect, MqttServerName mqttServerName, MqttServerUrl mqttServerUrl,
					MqttClientId clientId) {
			}
		};
	}

	public void setAutoReconnect(boolean autoReconnect) {
		this.autoReconnect = autoReconnect;
	}

	public boolean getAutoReconnect() {
		return autoReconnect;
	}

	public String getLwtTopic() {
		return lwtTopic;
	}

	public void setLwtRetain(boolean retain) {
		this.lwtRetain = retain;
	}

	public boolean getLwtRetain() {
		return lwtRetain;
	}

	public Long getLastStateDeathPayloadTimestamp() {
		return lastStateDeathPayloadTimestamp;
	}

	public boolean isConnected() {
		if (client != null) {
			return client.isConnected();
		} else {
			return false;
		}
	}

	public boolean isConnectedAndResubscribed() {
		if (client != null) {
			return client.isConnected() && resubscribed;
		} else {
			return false;
		}
	}

	/**
	 * Whether every subscription made on the current connection has been granted by the MQTT Server. Until it has, the
	 * BIRTH is withheld, and an application that publishes its own ONLINE STATE outside
	 * {@link #publishBirthMessage()} must hold it back as well.
	 *
	 * Unlike {@link #isConnectedAndResubscribed()}, which is true once the subscribe requests have been sent, this is
	 * true only once their SUBACKs have arrived and none was refused. It is false whenever the client is not
	 * connected, and from a reconnect until that connection's own SUBACKs are in.
	 *
	 * @return true if the client is connected and the subscriptions on the current connection have all been confirmed
	 */
	public boolean isSubscriptionsConfirmed() {
		TahuMqttAsyncClient session = client;
		return session != null && session.isConnected()
				&& subscriptionsConfirmedGeneration == connectGeneration.get();
	}

	/*
	 * Writes off the current connection's subscription confirmation, and with it any SUBACK still to arrive for it and
	 * its pending SUBACK timeout. Called when the connection is lost, torn down, or found to be refused a subscription.
	 * Under clientLock this also stops onSubscriptionsConfirmed() from publishing a BIRTH for it afterwards.
	 */
	private void invalidateSubscriptions() {
		connectGeneration.incrementAndGet();
		cancelSubAckWatchdog();
	}

	private static boolean isRefused(int grantedQos) {
		return grantedQos == SUBACK_FAILURE;
	}

	/*
	 * Whether every SUBACK return code grants its subscription. A missing or short array confirms nothing.
	 */
	private static boolean isGranted(int[] grantedQos, int expectedCount) {
		if (grantedQos == null || grantedQos.length != expectedCount) {
			return false;
		}
		for (int granted : grantedQos) {
			if (isRefused(granted)) {
				return false;
			}
		}
		return true;
	}

	/**
	 * Sets whether a subscription refused by the MQTT Server on a live connection cycles the connection.
	 *
	 * A subscription refused while connectComplete() re-subscribes always cycles the connection, and the refused
	 * subscription is kept, so it is retried - and refused - on every reconnect until the MQTT Server allows it. With
	 * this set, one refused by {@link #subscribe(String, int)} or {@link #subscribe(String[], int[])} on a live
	 * connection does the same, rather than leaving the client connected and announced ONLINE without it. Without it,
	 * a topic refused on a live connection is not kept, so it is not retried - and refused - on every reconnect.
	 *
	 * @param reconnectOnRefusedSubscription true to cycle the connection on a refused subscription
	 */
	public void setReconnectOnRefusedSubscription(boolean reconnectOnRefusedSubscription) {
		this.reconnectOnRefusedSubscription = reconnectOnRefusedSubscription;
	}

	public boolean isReconnectOnRefusedSubscription() {
		return reconnectOnRefusedSubscription;
	}

	/**
	 * Sets how long the SUBACKs for the subscriptions made on connecting may take before the connection is cycled.
	 *
	 * @param subAckTimeoutMillis the timeout in milliseconds, 0 to wait indefinitely, or a negative value for the
	 *            default of keepAlive * 2 seconds (60 seconds when keepAlive is disabled)
	 */
	public void setSubAckTimeout(long subAckTimeoutMillis) {
		this.subAckTimeoutMillis = subAckTimeoutMillis;
	}

	/**
	 * Returns how long the SUBACKs for the subscriptions made on connecting may take before the connection is cycled.
	 *
	 * @return the timeout in milliseconds, or 0 if there is none
	 */
	public long getSubAckTimeout() {
		long timeout = subAckTimeoutMillis;
		if (timeout >= 0) {
			return timeout;
		}
		return keepAlive > 0 ? keepAlive * 2000L : 60000L;
	}

	public long getConnectDuration() throws TahuException {
		if (getConnectTime() != null) {
			Date now = new Date();
			return now.getTime() - getConnectTime().getTime();
		} else if (getDisconnectTime() != null) {
			Date now = new Date();
			return -(now.getTime() - getDisconnectTime().getTime());
		} else {
			throw new TahuException(TahuErrorCode.INTERNAL_ERROR, "Connect time is unknown");
		}
	}

	/**
	 * Returns the availability as a percentage, calculated by uptime/(uptime+downtime).
	 * 
	 * @return a double representing the percentage of availability
	 * @throws TahuException
	 */
	public double getAvailability() throws TahuException {
		if (getConnectTime() != null) {
			Date now = new Date();
			totalUptime = totalUptime + (now.getTime() - getConnectTime().getTime());
		}
		if (getDisconnectTime() != null) {
			Date now = new Date();
			totalDowntime = totalDowntime + (now.getTime() - getDisconnectTime().getTime());
		}

		if ((totalUptime + totalDowntime == 0)) {
			throw new TahuException(TahuErrorCode.INTERNAL_ERROR, "Connect time is unknown");
		}

		return (totalUptime / (totalUptime + totalDowntime)) * 100.0;
	}

	public void resetAvailability() {
		totalUptime = 0;
		totalDowntime = 0;
	}

	public int getBufferedMessageCount() {
		try {
			return client.getBufferedMessageCount();
		} catch (Exception e) {
			logger.debug("Failed to get the MQTT Client Buffered Message Count", e);
			return 0;
		}
	}

	public int getInFlightMessageCount() {
		try {
			return client.getInFlightMessageCount();
		} catch (Exception e) {
			logger.debug("Failed to get the MQTT Client In-Flight Message Count", e);
			return 0;
		}
	}

	public Debug getDebug() {
		try {
			return client.getDebug();
		} catch (Exception e) {
			logger.debug("Failed to get the MQTT Client Debug info", e);
			return null;
		}
	}

	public Properties getClientCommsDebug() {
		if (client != null) {
			return client.getClientCommsDebug();
		} else {
			return null;
		}
	}

	/**
	 * Paho's internal client state, passed through unchanged for diagnostics.
	 *
	 * Its {@code maxInflight} is Paho's in-flight window, which is the configured limit plus a 64-slot reserve for
	 * QoS 0 - 32832 for the default 32768 - not the configured limit; use {@link #getMaxInflightMessages()} for that.
	 * Its {@code actualInFlight} can briefly read the configured limit + 1, while one QoS 0 publish is being written.
	 *
	 * @return Paho's client state, or null when there is no MQTT client
	 */
	public Properties getClientStateDebug() {
		if (client != null) {
			return client.getClientStateDebug();
		} else {
			return null;
		}
	}

	public Properties getConOptions() {
		if (client != null) {
			return client.getConOptions();
		} else {
			return null;
		}
	}

	public Date getClientInitDateTime() {
		return client.getClientInitDateTime();
	}

	/**
	 * Returns a {@link Date} instance representing the online date.
	 * 
	 * @return the online date.
	 */
	public Date getOnlineDateTime() {
		return this.onlineDate;
	}

	/**
	 * Renews the online date.
	 */
	public void renewOnlineDate() {
		this.onlineDate = new Date();
	}

	/**
	 * Returns a {@link Date} instance representing the offline date.
	 * 
	 * @return the offline date.
	 */
	public Date getOfflineDateTime() {
		return this.offlineDate;
	}

	/**
	 * Renews the offline date.
	 */
	public void renewOfflineDate() {
		this.offlineDate = new Date();
	}

	/**
	 * Publishes a message, or buffers it in FIFO order if it cannot be published immediately.
	 *
	 * A QoS > 0 message needs an in-flight permit. Rather than waiting for one - which is what deadlocked this client
	 * against {@link #deliveryComplete(IMqttDeliveryToken)} - a message that cannot get a permit immediately is
	 * appended to the publish buffer and sent later by the drain thread.
	 *
	 * Once the buffer is non-empty every subsequent QoS > 0 message is appended to it until it drains, so buffered
	 * messages are sent in submission order while sends keep succeeding. That ordering is BEST EFFORT: it is not held
	 * across a failed send, and MQTT does not order messages across an in-flight window greater than one in any case.
	 * Callers that need a strict sequence must carry it in the payload.
	 *
	 * QoS 0 is never buffered - it takes no permit and is always sent immediately, so it may overtake queued QoS > 0
	 * messages while the in-flight window is exhausted.
	 *
	 * @return the delivery token if the message was published inline, or <b>null</b> if it was buffered. A null return
	 *         means the message is queued, not lost - callers must not treat it as a failure.
	 * @throws TahuException if the client is not usable, the publish itself failed, or the buffer is full
	 */
	public IMqttDeliveryToken publish(String topic, byte[] payload, int qos, boolean retained) throws TahuException {
		return publish(topic, payload, qos, retained, true);
	}

	/**
	 * As {@link #publish(String, byte[], int, boolean)}.
	 *
	 * @param handBack whether the message goes to the {@link UnacknowledgedPublishCallback} if its connection ends
	 *        before it is acknowledged. False for the BIRTH and LWT messages this client publishes for itself: they
	 *        speak for the connection they were sent on, and one published again later would report a state that has
	 *        passed. An application passes false for the same reason - for a message it builds again on its next
	 *        connection anyway, such as a current value it publishes whenever it comes online.
	 *
	 *        The BIRTH and LWT messages go through this method directly. A subclass that overrides
	 *        {@link #publish(String, byte[], int, boolean)} to see every publish must override this one as well.
	 */
	public IMqttDeliveryToken publish(String topic, byte[] payload, int qos, boolean retained, boolean handBack)
			throws TahuException {
		try {
			if (client == null) {
				throw new TahuException(TahuErrorCode.INTERNAL_ERROR,
						"MQTT client: " + clientId.getMqttClientId() + " is null");
			} else if (client.isConnected()) {
				return publishOrBuffer(topic, payload, qos, retained, handBack);
			} else {
				throw new TahuException(TahuErrorCode.INTERNAL_ERROR,
						"MQTT client: " + clientId.getMqttClientId() + " is not connected");
			}
		} catch (TahuException e) {
			/*
			 * No InterruptedException handler here, deliberately. 3.x added one to distinguish an interrupt that is
			 * part of an intentional disconnect from one that silently dropped a message - but that only mattered while
			 * publish() could block. The interruptible semaphore.acquire() is gone, replaced by a non-blocking
			 * tryAcquire() plus the publish buffer, so nothing in the try above can throw InterruptedException and Java
			 * would reject a catch for it. The failure mode that change guarded against cannot arise on this path.
			 *
			 * Its underlying concern does still apply, in a new form: publish() returns null when a message is
			 * buffered, and callers that treat null as failure - or ignore it - can lose a BIRTH or an LWT. That is
			 * tracked separately, not papered over here.
			 */
			throw e;
		} catch (Exception e) {
			throw new TahuException(TahuErrorCode.INTERNAL_ERROR, e);
		}
	}

	/**
	 * Decides - atomically with respect to the buffer - whether a message is published now or queued.
	 *
	 * The whole decision runs under {@link #publishOrderLock} so that a message cannot overtake one already queued -
	 * except across a failed buffered send, where the lock is released between the failure and the re-queue. It
	 * NEVER waits for a permit while holding a lock: the inline path uses a non-blocking {@link Semaphore#tryAcquire()}
	 * and falls back to buffering. That is what keeps {@link #deliveryComplete(IMqttDeliveryToken)} - which needs only
	 * {@link #messageLock} - able to return permits at all times.
	 *
	 * Lock order is always publishOrderLock -> messageLock. deliveryComplete() takes messageLock only, so there is no
	 * cycle.
	 */
	private IMqttDeliveryToken publishOrBuffer(String topic, byte[] payload, int qos, boolean retained,
			boolean handBack) throws TahuException {
		/*
		 * A QoS 0 message can go out ahead of buffered QoS > 0 ones during a stall. That is deliberate: MQTT only
		 * orders within a QoS level, and holding live fire-and-forget data behind a stalled acknowledged queue would
		 * make it stale for no delivery benefit.
		 *
		 * Deliberately OUTSIDE publishOrderLock, and it has to be for that to hold at all. The drain thread
		 * holds that monitor across client.publish() for every buffered message, and Java monitors are not fair, so a
		 * QoS 0 publisher that took it would queue behind the drain rather than slot in between its iterations -
		 * measured at 500-900ms against a five message backlog, and it scales with buffer depth. This path touches
		 * neither publishBuffer nor semaphore, only the volatile client, so it needs no lock at all. Every Sparkplug
		 * publish is QoS 0, and EdgeClient publishes while holding its own clientLock, so a QoS 0 publisher stalled
		 * here stalls the whole Sparkplug path with it - sequence number allocation included.
		 */
		if (qos == 0) {
			// Read once: disconnect() nulls the field without holding publishOrderLock, and holding it here would
			// not have helped anyway.
			final TahuMqttAsyncClient publishClient = client;
			try {
				logger.debug("{}: Publishing with QoS0 on {}, Payload size = {}", getClientId(), topic, payload.length);
				IMqttDeliveryToken token = publishClient.publish(topic, payload, qos, retained);
				lastPublished = new PublishedMessage(publishClient, token);
				return token;
			} catch (Throwable t) {
				throw new TahuException(TahuErrorCode.INTERNAL_ERROR, t);
			}
		}

		synchronized (publishOrderLock) {
			// Order preservation among QoS > 0: anything queued means this message queues behind it
			if (!publishBuffer.isEmpty()) {
				bufferPublish(topic, payload, qos, retained, handBack, "buffer is draining");
				return null;
			}

			final Semaphore permitHolder = semaphore;
			if (permitHolder == null) {
				throw new TahuException(TahuErrorCode.INTERNAL_ERROR, "MQTT client: " + clientId.getMqttClientId()
						+ " has no in-flight window - it has never connected");
			}

			// Non-blocking on purpose - never wait for a permit while holding a lock
			if (!permitHolder.tryAcquire()) {
				bufferPublish(topic, payload, qos, retained, handBack, "no in-flight permit available");
				return null;
			}

			logger.trace("{}: Took permit in publish - available permits remaining: {}", getClientId(),
					permitHolder.availablePermits());
			return publishWithPermit(permitHolder, topic, payload, qos, retained, handBack,
					System.currentTimeMillis());
		}
	}

	/**
	 * Publishes a message for which an in-flight permit has already been taken.
	 *
	 * Ownership of the permit transfers to this method: on success it belongs to
	 * {@link #deliveryComplete(IMqttDeliveryToken)}, and on failure it is released here. Callers must not release it
	 * themselves.
	 *
	 * Must be called holding {@link #publishOrderLock}.
	 */
	private IMqttDeliveryToken publishWithPermit(Semaphore permitHolder, String topic, byte[] payload, int qos,
			boolean retained, boolean handBack, long publishedTime) throws TahuException {
		// Reentrant - every caller already holds this. Taken explicitly so publish ordering cannot be bypassed.
		synchronized (publishOrderLock) {
			boolean handedOff = false;
			try {
				synchronized (messageLock) {
					logger.debug("{}: Publishing with QoS{} on {}, Payload size = {}", getClientId(), qos, topic,
							payload.length);
					final TahuMqttAsyncClient publishClient = client;
					IMqttDeliveryToken token = publishClient.publish(topic, payload, qos, retained);
					lockedMessageSet.add(token.getMessageId());
					handedOff = true;
					lastPublished = new PublishedMessage(publishClient, token);
					if (handBack && unacknowledgedPublishCallback != null) {
						// Noted on the client it was sent on, so it is handed back when that connection ends and
						// only then
						publishClient.trackUnacknowledged(token,
								new UnacknowledgedPublish(topic, payload, qos, retained, true, publishedTime));
					}
					return token;
				}
			} catch (Throwable t) {
				logger.error("{}: Failed to publish on {} - releasing permit - available permits: {}", getClientId(),
						topic, permitHolder.availablePermits(), t);
				throw new TahuException(TahuErrorCode.INTERNAL_ERROR, t);
			} finally {
				// Release only if the message never reached the MQTT client. Once it has, the permit belongs to
				// deliveryComplete(). If lockedMessageSet.add() is what failed, releasing here is still correct -
				// deliveryComplete()'s remove() will return false and it will not release a second time.
				if (!handedOff) {
					permitHolder.release();
				}
			}
		}
	}

	/*
	 * The only four ways publishBuffer may be mutated. Every one of them keeps publishBufferBytes in step, which is
	 * why they exist: an add or a remove that forgot the total would leave the client refusing publishes against a
	 * buffer that had already drained. All must be called holding publishOrderLock.
	 */
	private void bufferAddLast(BufferedPublish message) {
		publishBuffer.addLast(message);
		publishBufferBytes += message.payload.length;
	}

	private void bufferAddFirst(BufferedPublish message) {
		publishBuffer.addFirst(message);
		publishBufferBytes += message.payload.length;
	}

	private BufferedPublish bufferRemoveFirst() {
		BufferedPublish message = publishBuffer.removeFirst();
		publishBufferBytes -= message.payload.length;
		return message;
	}

	private void bufferClear() {
		publishBuffer.clear();
		publishBufferBytes = 0;
	}

	/**
	 * Empties the publish buffer of messages that will not be sent. The ones owed to the
	 * {@link UnacknowledgedPublishCallback} are kept for {@link #handBackUnacknowledged}; the rest are counted as
	 * discarded. Must be called holding {@link #publishOrderLock}.
	 *
	 * @return how many were kept to hand back
	 */
	private int bufferDiscard() {
		int kept = 0;
		for (BufferedPublish message : publishBuffer) {
			if (keepToHandBack(message)) {
				kept++;
			}
		}
		// Counted, not just logged: publish() told these callers the message was queued, not lost, so for a message
		// that is not handed back this is the only place the loss is reported
		publishBufferDiscardedMessageCount += publishBuffer.size() - kept;
		bufferClear();
		return kept;
	}

	/**
	 * Keeps a message that will not be sent for the {@link UnacknowledgedPublishCallback}, if it is owed to one. Must
	 * be called holding {@link #publishOrderLock}.
	 *
	 * @return false if the message is not handed back, and so is lost
	 */
	private boolean keepToHandBack(BufferedPublish message) {
		return keepToHandBack(message, false);
	}

	/**
	 * As {@link #keepToHandBack(BufferedPublish)}.
	 *
	 * @param first true to keep the message ahead of the ones already kept: it was taken from the head of the publish
	 *            buffer before they were discarded from it, so it is older than all of them
	 */
	private boolean keepToHandBack(BufferedPublish message, boolean first) {
		if (!message.handBack || unacknowledgedPublishCallback == null) {
			return false;
		}
		UnacknowledgedPublish kept =
				new UnacknowledgedPublish(message.topic, message.payload, message.qos, message.retained, false,
						message.publishedTime);
		if (first) {
			// Behind the ones the session had sent, which a lost session's teardown keeps here too and are older
			int at = 0;
			for (int i = discardedToHandBack.size() - 1; i >= 0; i--) {
				if (discardedToHandBack.get(i).isSent()) {
					at = i + 1;
					break;
				}
			}
			discardedToHandBack.add(at, kept);
		} else {
			discardedToHandBack.add(kept);
		}
		return true;
	}

	/**
	 * Appends a message to the publish buffer. Must be called holding {@link #publishOrderLock}.
	 *
	 * The buffer is bounded. An unbounded one would simply move the original failure mode from thread exhaustion to
	 * heap exhaustion under a sustained server stall, so at capacity the newest message is rejected and the caller is
	 * told - letting it fall back to its own store-and-forward rather than silently losing data.
	 *
	 * INVARIANT: only QoS > 0 messages are ever buffered. The drain thread relies on this - it takes a permit before
	 * dequeuing, so a buffered QoS 0 message (which needs no permit and is never ACKed) would stall the buffer for as
	 * long as the in-flight window stayed exhausted.
	 * TahuClientPublishBufferTest#bufferNeverHoldsQos0Messages guards it.
	 *
	 * A message is also rejected when no drain thread owns the buffer, for the same reason as a full one: nothing
	 * would ever send it. That state is not reachable during a live session - connect() starts the drain before the
	 * Paho client exists, and publish() cannot get here with no client - so it means the disconnect is already
	 * tearing this client down. Accepting there would return null - telling the caller the message is queued rather
	 * than lost - for a message certain to be discarded by the disconnect that is already running.
	 */
	private void bufferPublish(String topic, byte[] payload, int qos, boolean retained, boolean handBack,
			String reason) throws TahuException {
		// Reentrant - every caller already holds this. Taken explicitly so the buffer can never be mutated without it.
		synchronized (publishOrderLock) {
			if (publishBufferDrain == null) {
				// A refusal, not a discard: the caller is told in time to store the message itself.
				publishBufferRejectedMessageCount++;
				throw new TahuException(TahuErrorCode.INTERNAL_ERROR,
						"MQTT client: " + clientId.getMqttClientId() + " is disconnecting - no publish buffer drain "
								+ "thread to send a buffered message, rejecting publish on " + topic);
			}

			if (publishBuffer.size() >= getPublishBufferCapacity()) {
				publishBufferRejectedMessageCount++;
				throw new TahuException(TahuErrorCode.INTERNAL_ERROR,
						"MQTT client: " + clientId.getMqttClientId() + " publish buffer is full ("
								+ publishBuffer.size() + "/" + getPublishBufferCapacity()
								+ ") - rejecting publish on " + topic);
			}

			// Checked before the budget so the message names the payload rather than the buffer's current state -
			// a message this size will never fit, whatever else is queued, and saying so is more use than "full".
			if (payload.length > getPublishBufferByteCapacity()) {
				publishBufferRejectedMessageCount++;
				throw new TahuException(TahuErrorCode.INTERNAL_ERROR,
						"MQTT client: " + clientId.getMqttClientId() + " payload of " + payload.length
								+ " bytes exceeds the whole publish buffer budget of " + getPublishBufferByteCapacity()
								+ " bytes - rejecting publish on " + topic);
			}

			if (publishBufferBytes + payload.length > getPublishBufferByteCapacity()) {
				publishBufferRejectedMessageCount++;
				throw new TahuException(TahuErrorCode.INTERNAL_ERROR,
						"MQTT client: " + clientId.getMqttClientId() + " publish buffer is at its byte capacity ("
								+ publishBufferBytes + "/" + getPublishBufferByteCapacity() + " bytes, "
								+ publishBuffer.size() + " messages) - rejecting publish on " + topic);
			}

			bufferAddLast(new BufferedPublish(topic, payload, qos, retained, handBack));
			long now = System.currentTimeMillis();
			if (publishBuffer.size() == 1 && now - lastBufferingWarnTime >= BUFFERING_WARN_INTERVAL) {
				lastBufferingWarnTime = now;
				logger.warn("{}: Buffering publish on {} - {} - subsequent messages will queue behind it",
						getClientId(), topic, reason);
			} else {
				logger.debug("{}: Buffering publish on {} - {} - buffer depth is now {}", getClientId(), topic, reason,
						publishBuffer.size());
			}
			publishOrderLock.notifyAll();
		}
	}

	/**
	 * @return the number of messages currently waiting in the publish buffer. 0 in normal operation - a sustained
	 *         non-zero value means the MQTT server is not acknowledging fast enough.
	 */
	public int getPublishBufferDepth() {
		synchronized (publishOrderLock) {
			return publishBuffer.size();
		}
	}

	/**
	 * @return the number of publishes refused because the publish buffer was already at capacity, for the life of
	 *         this client. Any non-zero value means the MQTT server stalled for longer than the buffer could absorb.
	 *         These are refusals rather than losses from the caller's point of view:
	 *         {@link #publish(String, byte[], int, boolean)} throws, so the caller knows immediately and can fall
	 *         back to its own store and forward. For messages this client accepted and then could not send, see
	 *         {@link #getPublishBufferDiscardedMessageCount()}.
	 */
	public long getPublishBufferRejectedMessageCount() {
		synchronized (publishOrderLock) {
			return publishBufferRejectedMessageCount;
		}
	}

	/**
	 * @return the number of buffered publishes this client accepted and then did not send, for the life of this
	 *         client. Every one of them is lost data the caller could not see coming, because
	 *         {@link #publish(String, byte[], int, boolean)} returned null - queued rather than lost - before the
	 *         loss happened. Two routes reach it:
	 *         <ul>
	 *         <li>a buffered message dropped once its retry window is spent - see requeueOrDrop();</li>
	 *         <li>the whole buffer discarded at disconnect, counted by the number of entries cleared. Since
	 *         connect() disconnects first, an ordinary reconnect takes this route: a queued message must not be
	 *         replayed onto the next session, so it is discarded here and counted.</li>
	 *         </ul>
	 *         A message handed to an {@link UnacknowledgedPublishCallback} instead is not counted: the application
	 *         has it back. Without a callback there is no way for the caller to store these rather than lose them.
	 */
	public long getPublishBufferDiscardedMessageCount() {
		synchronized (publishOrderLock) {
			return publishBufferDiscardedMessageCount;
		}
	}

	/*
	 * A message that could not be published immediately and is waiting its turn in the publish buffer.
	 */
	private static class BufferedPublish {
		private final String topic;
		private final byte[] payload;
		private final int qos;
		private final boolean retained;

		/* Whether the message is handed back if it is sent and its connection then ends before it is acknowledged. */
		private final boolean handBack;

		/* When the application published the message, which is when it was buffered. */
		private final long publishedTime = System.currentTimeMillis();

		/*
		 * Send attempts made so far. Paho only retries messages it has accepted; a throw from its publish() means the
		 * message never entered its outbound queue or persistence, so nothing else will resend it.
		 */
		private int attempts;

		/* When this message first failed to send, so the retry budget can be measured in wall clock. */
		private long firstFailureTime;

		private BufferedPublish(String topic, byte[] payload, int qos, boolean retained, boolean handBack) {
			this.topic = topic;
			this.payload = payload;
			this.qos = qos;
			this.retained = retained;
			this.handBack = handBack;
		}
	}

	/*
	 * Returns the drain now running - the one started here, or the one that already was - so the caller can bind it
	 * to the session it builds with bindPublishBufferDrain().
	 */
	private PublishBufferDrain startPublishBufferDrainThread() {
		synchronized (publishOrderLock) {
			if (publishBufferDrain != null) {
				// Unbound until the caller binds it to its new session. Left tied to the previous one, a late
				// connectionLost() from that session could stop it first - and the bind would then be skipped,
				// leaving the new session with no drain at all.
				publishBufferDrainSession = null;
				return publishBufferDrain;
			}

			/*
			 * A new session never inherits queued messages. disconnect() is supposed to have discarded them, and
			 * this does not trust that it did - any teardown path that skipped it, or anything that reached the
			 * buffer after it ran, would otherwise be replayed here on a connection it was not addressed to.
			 */
			if (!publishBuffer.isEmpty()) {
				int discarding = publishBuffer.size();
				int kept = bufferDiscard();
				logger.warn("{}: Discarding {} buffered publishes left from a previous session, {} of them to hand "
						+ "back", getClientId(), discarding, kept);
			}

			publishBufferDrain = new PublishBufferDrain();
			publishBufferDrainThread = new Thread(publishBufferDrain,
					"TahuPublishBufferDrain-" + getClientId().getMqttClientId());
			publishBufferDrainThread.setDaemon(true);
			publishBufferDrainSession = null;
			publishBufferDrainThread.start();
			logger.debug("{}: Started the publish buffer drain thread", getClientId());
			return publishBufferDrain;
		}
	}

	/*
	 * Binds the drain to the Paho client of the session it was started for. Skipped if that drain has been stopped
	 * in the meantime - a teardown can land between the start and the bind, and a newer session's drain must not be
	 * bound to this older client.
	 */
	private void bindPublishBufferDrain(PublishBufferDrain drain, TahuMqttAsyncClient session) {
		synchronized (publishOrderLock) {
			if (drain != null && publishBufferDrain == drain) {
				publishBufferDrainSession = session;
			}
		}
	}

	/*
	 * Stops the drain when the session it serves is lost.
	 *
	 * disconnect() is otherwise the only thing that stops it, so an application that replaces a client whose
	 * connection was lost - building a new client rather than disconnecting the old one - left the old drain parked
	 * in wait() for the life of the JVM, holding this client and its buffer from garbage collection. A server that
	 * drops every session made that one thread per reconnect, without bound.
	 *
	 * Nothing deliverable is lost by stopping it here. publish() refuses everything once the connection is down, so
	 * nothing new reaches the buffer, and the next session's startPublishBufferDrainThread() discards whatever the
	 * lost session left in it anyway. Stopping now only brings that discard forward.
	 */
	private void shutdownPublishBufferDrainForLostSession(TahuMqttAsyncClient session) {
		try {
			final Thread drainThread;
			synchronized (publishOrderLock) {
				// The identity test and the stop share one critical section, so a newer session cannot start its
				// drain in between and have it stopped in place of this one
				if (publishBufferDrain == null || session == null || publishBufferDrainSession != session) {
					return;
				}
				logger.debug("{}: Stopping the publish buffer drain thread - its session was lost", getClientId());
				// The messages the lost session had sent are older than the ones its buffer is about to give up.
				// Kept ahead of them in this one critical section, so whichever hand-back runs first has them in
				// order
				discardedToHandBack.addAll(session.takeUnacknowledged());
				drainThread = stopPublishBufferDrain();
			}
			if (drainThread != null) {
				drainThread.interrupt();
			}
		} catch (Exception e) {
			logger.error("{}: Failed to stop the publish buffer drain thread of a lost session", getClientId(), e);
		}
	}

	/*
	 * Waits, bounded, for the client to be able to publish inline again - a free in-flight permit and an empty
	 * buffer, the two conditions publishOrBuffer() would otherwise buffer on.
	 *
	 * Must be called with clientLock released. Both conditions clear only when deliveryComplete() returns a permit,
	 * and deliveryComplete() runs on Paho's single callback thread - so a caller that blocks that thread, or that
	 * holds a lock that thread needs, waits for something only it can deliver. It returns the moment the window
	 * opens, and gives up early if the client goes away, since neither condition can clear after that.
	 */
	private void awaitPublishableWindow(long timeoutMillis) {
		long deadline = System.currentTimeMillis() + timeoutMillis;
		while (System.currentTimeMillis() < deadline) {
			if (getAvailablePublishPermits() > 0 && getPublishBufferDepth() == 0) {
				return;
			}
			if (semaphore == null || client == null || !client.isConnected()) {
				return;
			}
			try {
				Thread.sleep(BIRTH_BACKPRESSURE_POLL);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
		}
	}

	/**
	 * Waits, bounded, for the publish buffer to drain.
	 *
	 * Called from disconnect() BEFORE the LWT is published, so the LWT can go out inline at its configured QoS and be
	 * acknowledged rather than queued behind the backlog into a buffer that is about to be torn down.
	 *
	 * Deliberately NOT called from publishLwt(). That method holds {@link #lwtDeliveryLock}, and
	 * {@link #deliveryComplete(IMqttDeliveryToken)} needs the same monitor before it can return an in-flight permit -
	 * so waiting there would block the very mechanism that drains the buffer, and the wait could never succeed. Here
	 * the calling thread holds only clientLock, which neither the drain thread nor deliveryComplete() takes.
	 */
	private void awaitPublishBufferDrained(long timeoutMillis) {
		int depth = getPublishBufferDepth();
		if (depth == 0) {
			return;
		}

		logger.info("{}: Waiting up to {}ms for {} buffered publishes to drain before publishing the LWT",
				getClientId(), timeoutMillis, depth);
		long deadline = System.currentTimeMillis() + timeoutMillis;
		long noProgressTimeout = Math.max(DRAIN_NO_PROGRESS_FLOOR, timeoutMillis / DRAIN_NO_PROGRESS_FRACTION);
		int lastDepth = depth;
		int lastPermits = getAvailablePublishPermits();
		long lastProgress = System.currentTimeMillis();
		while (System.currentTimeMillis() < deadline) {
			if (getPublishBufferDepth() == 0) {
				logger.debug("{}: Publish buffer drained before the LWT", getClientId());
				return;
			}

			// The same conditions the drain refuses to publish under - waiting past them cannot achieve anything,
			// and every millisecond here is spent holding clientLock
			if (semaphore == null || client == null || !client.isConnected()) {
				logger.debug("{}: Stopped waiting for the publish buffer - the client can no longer publish",
						getClientId());
				return;
			}

			/*
			 * Give up when nothing is moving, rather than when the waiter happens to be a particular thread.
			 *
			 * The wait is starved whenever the callback thread cannot reach deliveryComplete(), and that is not only
			 * when this thread IS the callback thread. Paho dispatches deliveryComplete, messageArrived and
			 * connectComplete from one queue on one thread, so a callback ahead of deliveryComplete that blocks on
			 * any lock this waiter holds starves it just as completely - and that lock can belong to the embedder,
			 * where nothing here can see it. Testing progress instead covers every such topology, including the ones
			 * we have not thought of.
			 *
			 * A draining buffer moves in steps: a permit returns, depth falls. Neither changing for this long means
			 * nothing is servicing it.
			 */
			int currentDepth = getPublishBufferDepth();
			int currentPermits = getAvailablePublishPermits();
			if (currentDepth != lastDepth || currentPermits != lastPermits) {
				lastDepth = currentDepth;
				lastPermits = currentPermits;
				lastProgress = System.currentTimeMillis();
			} else if (System.currentTimeMillis() - lastProgress >= noProgressTimeout) {
				logger.debug("{}: Stopped waiting for the publish buffer - no progress for {}ms, so nothing is "
						+ "servicing it", getClientId(), noProgressTimeout);
				return;
			}
			try {
				Thread.sleep(DRAIN_WAIT_POLL);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return;
			}
		}
		logger.warn("{}: Publish buffer still holds {} messages after {}ms - the LWT will fall back to QoS 0, and "
				+ "anything still queued will be discarded", getClientId(), getPublishBufferDepth(), timeoutMillis);
	}

	/*
	 * Stops the drain thread without letting a failure abort a disconnect that is already in progress.
	 *
	 * Called from both arms of disconnect(): a client that was never created still has a drain thread to stop,
	 * because connect() starts it before the Paho client is built.
	 */
	private void shutdownPublishBufferDrainThreadQuietly() {
		try {
			shutdownPublishBufferDrainThread();
		} catch (Exception e) {
			logger.error("{}: Failed to shutdown publish buffer drain thread", getClientId());
		}
	}

	private void shutdownPublishBufferDrainThread() {
		final Thread drainThread;
		synchronized (publishOrderLock) {
			drainThread = stopPublishBufferDrain();
		}
		if (drainThread != null) {
			drainThread.interrupt();
		}
	}

	/*
	 * The part of stopping the drain that needs publishOrderLock. The caller must hold it, and must interrupt the
	 * returned thread - if any - only after releasing it, so the drain does not wake into a lock it cannot take.
	 *
	 * @return the drain thread to interrupt, or null if no drain was running
	 */
	private Thread stopPublishBufferDrain() {
		/*
		 * Discard FIRST, and unconditionally - above the drain == null guard, not below it.
		 *
		 * A message can reach the buffer after the drain has already been stopped: publish() admits anything
		 * while client.isConnected() is true, which it remains from here until disconnectForcibly(), including
		 * across the deliberate sleep in disconnect(). Nothing owns those entries. Discarding them below the
		 * guard meant the next disconnect - connect() calls one before every attempt, and by then the drain is
		 * already null - returned without clearing, so connect()'s new drain thread found a non-empty buffer and
		 * flushed the previous session's messages onto the new connection. For a death certificate that is a
		 * retained "offline" arriving on a live session, ahead of the BIRTH queued behind it.
		 */
		if (!publishBuffer.isEmpty()) {
			int discarding = publishBuffer.size();
			long discardingBytes = publishBufferBytes;
			int kept = bufferDiscard();
			logger.warn("{}: Discarding {} buffered publishes ({} bytes) on shutdown, {} of them to hand back",
					getClientId(), discarding, discardingBytes, kept);
		}
		publishOrderLock.notifyAll();

		if (publishBufferDrain == null) {
			return null;
		}
		publishBufferDrain.setKeepRunning(false);
		publishBufferDrain.handBackRunsWhenRetired = handBackRuns;
		final Thread drainThread = publishBufferDrainThread;
		publishBufferDrain = null;
		publishBufferDrainThread = null;
		publishBufferDrainSession = null;
		// Again, now that keepRunning is false, so a drain parked in wait() sees the flag rather than relying on
		// the caller's interrupt to be what stops it.
		publishOrderLock.notifyAll();
		return drainThread;
	}

	/**
	 * Puts a failed send back at the head of the buffer, or drops it once its retry budget is spent.
	 *
	 * Paho does not rescue this message. Its QoS 1/2 redelivery only covers messages already accepted into its
	 * outbound queue and persistence, and a throw from its publish() means this one never got that far. If it is not
	 * re-queued here it is gone.
	 *
	 * The budget is a window of wall clock, not a count of attempts. The realistic failures - REASON_CODE_MAX_INFLIGHT
	 * (32202) when Tahu's permit count has drifted above Paho's window, or REASON_CODE_CLIENT_NOT_CONNECTED (32104) if
	 * the connection drops between the check and the send - are transient and clear on their own, which a count alone
	 * gave them no time to do.
	 *
	 * NOTE: the caller has already left the publishOrderLock block by the time this runs, so a concurrent publisher can
	 * slip in ahead of the message being re-queued. That reordering is accepted rather than prevented, so
	 * "back at the head" means ahead of everything still queued, not ahead of everything published after the failure.
	 *
	 * The drain is passed in so this can refuse to re-queue into a buffer it no longer owns. publishWithPermit()
	 * throws from inside a synchronized (publishOrderLock) block that the caller's catch sits outside of, so the
	 * monitor is released and re-acquired between the failed send and the re-queue - and a disconnect can win it in
	 * that gap, discard the buffer, retire this drain and let connect() start another. Putting the message back then
	 * hands a dead session's publish to the next session's drain, at the head of its queue, which is the replay
	 * c70d86f set out to make impossible. A null check on the field is not enough: by that point it is non-null and
	 * pointing at a different drain.
	 *
	 * @return how long the caller should wait before the next attempt, or 0 if the message was dropped. The caller
	 *         must do the waiting: this method holds publishOrderLock, and sleeping here would block every publisher
	 *         on this client for the duration of the backoff.
	 */
	private long requeueOrDrop(BufferedPublish attempted, Throwable cause, PublishBufferDrain drain) {
		if (attempted == null) {
			return 0;
		}

		synchronized (publishOrderLock) {
			if (drain != publishBufferDrain || !drain.keepRunning) {
				// Counted as a discard, not a rejection: publish() returned null for this message long ago. Kept
				// ahead of the buffer the teardown discarded, which this message was at the head of
				if (!keepToHandBack(attempted, true)) {
					publishBufferDiscardedMessageCount++;
				} else if (handBackRuns != drain.handBackRunsWhenRetired) {
					// The teardown that retired the drain has handed back already, and nothing else would hand this
					// message back before the next connect: the drain does it itself
					drain.handBackAfterTeardown = true;
				}
				logger.warn("{}: Discarding a buffered publish on {} - its session ended while the send was being "
						+ "retried, and it must not be replayed on the next one", getClientId(), attempted.topic,
						cause);
				return 0;
			}

			long now = System.currentTimeMillis();
			if (attempted.firstFailureTime == 0) {
				attempted.firstFailureTime = now;
			}
			attempted.attempts++;
			long elapsed = now - attempted.firstFailureTime;

			if (elapsed < MAX_BUFFERED_PUBLISH_RETRY_WINDOW && attempted.attempts < MAX_BUFFERED_PUBLISH_ATTEMPTS) {
				bufferAddFirst(attempted);
				// Every other write to the buffer notifies; this one did not, so a re-queued message could sit
				// unnoticed until some later publish happened to wake the drain
				publishOrderLock.notifyAll();
				long delay = Math.min(PUBLISH_BUFFER_POLL_INTERVAL * attempted.attempts,
						MAX_BUFFERED_PUBLISH_RETRY_DELAY);
				logger.warn("{}: Failed to send buffered publish on {} - re-queued at head, attempt {}, {}ms into a "
						+ "{}ms window, retrying in {}ms", getClientId(), attempted.topic, attempted.attempts, elapsed,
						MAX_BUFFERED_PUBLISH_RETRY_WINDOW, delay, cause);
				return delay;
			}

			// Counted, not just logged: publish() returned null for this message, so the caller was told it was
			// queued and, unless it is handed back, has no other way to learn that it was not sent.
			if (!keepToHandBack(attempted)) {
				publishBufferDiscardedMessageCount++;
			}
			logger.error("{}: Dropping buffered publish on {} after {} attempts over {}ms", getClientId(),
					attempted.topic, attempted.attempts, elapsed, cause);
			return 0;
		}
	}

	/*
	 * Drains the publish buffer head first as in-flight permits become available. FIFO on the happy path only -
	 * a failed send can be overtaken while it is re-queued.
	 *
	 * Permits are acquired WITHOUT holding publishOrderLock - only the dequeue-and-publish step takes it - so this
	 * thread can never block a caller or deliveryComplete().
	 *
	 * Relies on the buffer holding only QoS > 0 messages - see bufferPublish().
	 */
	private class PublishBufferDrain implements Runnable {

		private volatile boolean keepRunning = true;

		/* The value of handBackRuns when this drain was retired. Guarded by publishOrderLock. */
		private long handBackRunsWhenRetired;

		/*
		 * Set by requeueOrDrop() when it keeps this drain's message after the teardown that retired the drain has
		 * already handed back. Written under publishOrderLock, and read only by the drain's own thread.
		 */
		private volatile boolean handBackAfterTeardown;

		private void setKeepRunning(boolean keepRunning) {
			this.keepRunning = keepRunning;
		}

		@Override
		public void run() {
			while (keepRunning) {
				try {
					synchronized (publishOrderLock) {
						while (keepRunning && publishBuffer.isEmpty()) {
							publishOrderLock.wait();
						}
						if (!keepRunning) {
							return;
						}
					}

					if (semaphore == null || client == null || !client.isConnected()) {
						// Nothing can be sent yet - leave the buffer intact and re-check shortly
						Thread.sleep(PUBLISH_BUFFER_POLL_INTERVAL);
						continue;
					}

					// Every buffered message is QoS > 0 - publishOrBuffer() sends QoS 0 straight to the MQTT
					// client and never queues it - so a permit is always required here.
					final Semaphore permitHolder = semaphore;
					if (!permitHolder.tryAcquire(PUBLISH_BUFFER_POLL_INTERVAL, TimeUnit.MILLISECONDS)) {
						continue;
					}

					boolean permitOwnershipTransferred = false;
					BufferedPublish attempted = null;
					long retryDelay = 0;
					boolean dropped = false;
					try {
						synchronized (publishOrderLock) {
							BufferedPublish head = publishBuffer.peekFirst();
							if (head == null) {
								continue;
							}

							bufferRemoveFirst();
							attempted = head;
							permitOwnershipTransferred = true;
							publishWithPermit(permitHolder, head.topic, head.payload, head.qos, head.retained,
									head.handBack, head.publishedTime);

							attempted = null;
							if (publishBuffer.isEmpty()) {
								// DEBUG, not INFO: this is the other half of the buffering pair above, and an
								// oscillating buffer would log it just as often. Publish Buffer Depth is where
								// the state is meant to be read.
								logger.debug("{}: Publish buffer drained", getClientId());
							}
						}
					} catch (Throwable t) {
						/*
						 * The backoff is taken here rather than inside requeueOrDrop(), which holds publishOrderLock.
						 * It matters that something waits: after a failure every delay point in this loop is skipped -
						 * the buffer is non-empty so wait() does not fire, the client still reports connected so the
						 * poll sleep is not taken, and tryAcquire() returns at once because the permit the failed send
						 * just released is free again. Without this the whole retry window is spent in microseconds.
						 */
						retryDelay = requeueOrDrop(attempted, t, this);
						/*
						 * Only while this drain is still the session's. Once a teardown has retired it, that teardown
						 * hands back what this kept together with the messages the session had sent, which are the
						 * older; handing back from here would put this newer message ahead of them. Unless the
						 * teardown had handed back before this message was kept: then it is left to this drain.
						 */
						dropped = attempted != null && retryDelay == 0
								&& (handBackAfterTeardown || keepRunning && this == publishBufferDrain);
					} finally {
						if (!permitOwnershipTransferred) {
							permitHolder.release();
						}
					}

					if (dropped) {
						// Outside publishOrderLock, as the application's callback must be
						handBackUnacknowledged(null, "a buffered publish could not be sent");
					}

					if (retryDelay > 0) {
						Thread.sleep(retryDelay);
					}
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
					return;
				} catch (Throwable t) {
					logger.error("{}: Publish buffer drain thread error", getClientId(), t);
				}
			}
		}
	}

	public void asyncPublish(String topic, byte[] payload, int qos, boolean retained) throws TahuException {
		Thread t = new Thread(new AsyncPublisher(topic, payload, qos, retained, false, 0, 0));
		t.start();
	}

	public void asyncPublish(String topic, byte[] payload, int qos, boolean retained, boolean retry, long retryDelay,
			int numAttempts) throws TahuException {
		Thread t = new Thread(new AsyncPublisher(topic, payload, qos, retained, retry, retryDelay, numAttempts));
		t.start();
	}

	/**
	 * Subscribes to a topic.
	 * 
	 * @param topic the topic.
	 * @param qos the quality of service (0, 1, or 2)
	 * 
	 * @return the granted QoS for the subscription
	 * @throws TahuException
	 */
	public int subscribe(String topic, int qos) throws TahuException {
		synchronized (clientLock) {
			if (client != null) {
				if (client.isConnected()) {
					try {
						logger.debug("{}: server {} - Attempting to subscribe on topic {} with QoS={}", getClientId(),
								getMqttServerName(), topic, qos);
						IMqttToken token = client.subscribe(topic, qos);
						logger.trace("{}: Waiting for subscription on {}", getClientId(), topic);
						token.waitForCompletion();
						logger.trace("{}: Done waiting for subscription on {}", getClientId(), topic);
						int[] grantedQos = token.getGrantedQos();
						logger.debug("{}: Granted QoS for subcription on {}: {}", getClientId(), topic, grantedQos[0]);
						if (grantedQos != null && grantedQos.length == 1) {
							// A refused topic is kept only with the opt-in, as in subscribe(String[], int[])
							if (!isRefused(grantedQos[0]) || reconnectOnRefusedSubscription) {
								subscriptions.put(topic, qos);
							} else {
								subscriptions.remove(topic);
							}
							if (isRefused(grantedQos[0])) {
								onSubscriptionRefused(topic);
							}
							return grantedQos[0];
						} else {
							String errorMessage = getClientId() + ": server " + getMqttServerName()
									+ " - Failed to subscribe to " + topic;
							logger.error(errorMessage);
							throw new TahuException(TahuErrorCode.NOT_AUTHORIZED, errorMessage);
						}
					} catch (MqttException e) {
						logger.error(getClientId() + ": server " + getMqttServerName() + " - Failed to subscribe to "
								+ topic);
						throw new TahuException(TahuErrorCode.INTERNAL_ERROR, e);
					}
				}
			}
			logger.debug("{}: Not connected and not subscribing to {} - just storing the subscription for now",
					getClientId(), topic);
			subscriptions.put(topic, qos);
			return qos;
		}
	}

	/**
	 * Subscribes to a set of topic.
	 * 
	 * @param topics the topics.
	 * @param qos the quality of service (0, 1, or 2)
	 * 
	 * @return the granted QoS levels for the subscriptions
	 * @throws TahuException
	 */
	public int[] subscribe(String[] topics, int[] qos) throws TahuException {
		synchronized (clientLock) {
			try {
				if (client != null) {
					if (client.isConnected()) {
						logger.debug("{}: Attempting to subscribe on topics {} with QoS={}", getClientId(), topics,
								qos);
						IMqttToken token = client.subscribe(topics, qos);
						logger.trace("{}: Waiting for subscription on {}", getClientId(), Arrays.toString(topics));
						token.waitForCompletion();
						logger.trace("{}: Done waiting for subscription on {}", getClientId(), Arrays.toString(topics));
						int[] grantedQos = token.getGrantedQos();
						if (grantedQos != null && grantedQos.length == topics.length) {
							/*
							 * Every granted topic is kept, whatever its position. A refused one is kept only when the
							 * application opted in to cycling: re-subscribing it in connectComplete() is refused again
							 * and forces a reconnect, so keeping it otherwise would reconnect forever - including one
							 * stored by an earlier grant. The connection is cycled at most once.
							 */
							String refused = null;
							for (int i = 0; i < topics.length; i++) {
								if (!isRefused(grantedQos[i])) {
									subscriptions.put(topics[i], qos[i]);
								} else {
									if (reconnectOnRefusedSubscription) {
										subscriptions.put(topics[i], qos[i]);
									} else {
										subscriptions.remove(topics[i]);
									}
									if (refused == null) {
										refused = topics[i];
									}
								}
							}

							if (refused != null) {
								onSubscriptionRefused(refused);
								throw new TahuException(TahuErrorCode.NOT_AUTHORIZED,
										"Failed to subscribe to " + refused);
							}

							return grantedQos;
						} else {
							throw new TahuException(TahuErrorCode.NOT_AUTHORIZED, "Failed to subscribe to " + topics);
						}
					}
				}

				for (int i = 0; i < topics.length; i++) {
					subscriptions.put(topics[i], qos[i]);
				}
				logger.debug("{}: Not connected and not subscribing to {} - just storing the subscription for now",
						getClientId(), Arrays.asList(topics));
				return qos;
			} catch (Exception e) {
				throw new TahuException(TahuErrorCode.INTERNAL_ERROR, e);
			}
		}
	}

	/**
	 * Unsubsribes from a topic.
	 * 
	 * @param topic the topic.
	 * @throws TahuException
	 */
	public void unsubscribe(String topic) throws TahuException {
		synchronized (clientLock) {
			if (client != null) {
				if (client.isConnected()) {
					try {
						logger.debug("{}: {} attempting to unsubscribe on topic {}", getClientId(), mqttServerName,
								topic);
						client.unsubscribe(topic);
					} catch (MqttException e) {
						throw new TahuException(TahuErrorCode.INTERNAL_ERROR, e);
					}
				}
			}
			subscriptions.remove(topic);
		}
	}

	/**
	 * Waits until the MQTT Server has processed every message this client published before the call.
	 *
	 * A publish returns once the message is queued. The message may then wait behind others in the MQTT client, in
	 * the socket, and in the MQTT Server's own read of the connection, so a caller that hands work from this
	 * connection to another one - a pool of clients publishing to the same topics - cannot tell when the other
	 * connection may publish without overtaking it. This asks the MQTT Server, which handles the packets of one
	 * connection in the order they were sent:
	 * <ol>
	 * <li>the publish buffer is left to drain;
	 * <li>the last message handed to the MQTT client is waited for - written to the socket at QoS 0, acknowledged
	 * above it. The MQTT client sends anything that is not a PUBLISH ahead of the PUBLISH messages it has queued, so
	 * the next step alone would overtake them;
	 * <li>an UNSUBSCRIBE is sent and its UNSUBACK waited for. The MQTT Server answers an UNSUBSCRIBE whether or not
	 * the topic filter matched a subscription, so this publishes nothing and changes nothing on the MQTT Server.
	 * </ol>
	 * Messages published by other threads while this is waiting are not covered, and neither is a QoS > 0 message
	 * that is still unacknowledged for a reason other than the queue.
	 *
	 * The publishes on this client must not overlap each other, as when every publisher holds one lock: only the
	 * last message handed to the MQTT client is waited for, and of two publishes at QoS 0 that overlap, the one noted
	 * as last may be the one queued first. The UNSUBSCRIBE could then be answered ahead of the other.
	 *
	 * Do not call this on the MQTT client's callback thread - from a message, connection or delivery callback or an
	 * action listener - or while holding a lock one of those callbacks takes. The MQTT client completes its tokens on
	 * that thread, so every wait here would last to its timeout and this would then return false.
	 *
	 * @param topicFilter the topic filter to unsubscribe from; one this client is not subscribed to. If it is, the
	 *            subscription is removed as by {@link #unsubscribe(String)}
	 * @param timeoutMillis the longest to wait, over all three steps
	 * @return true if the UNSUBACK arrived in time; false if the client is not connected, the time ran out, the
	 *         connection was lost or the thread was interrupted - the messages may then still be on their way
	 * @throws TahuException if the topic filter is not valid
	 */
	public boolean syncWithServer(String topicFilter, long timeoutMillis) throws TahuException {
		final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
		final TahuMqttAsyncClient session = client;
		if (session == null || !session.isConnected()) {
			return false;
		}

		try {
			while (getPublishBufferDepth() > 0) {
				long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
				if (remaining <= 0 || client != session || !session.isConnected()) {
					return false;
				}
				Thread.sleep(Math.min(SYNC_BUFFER_POLL_MILLIS, remaining));
			}

			PublishedMessage last = lastPublished;
			if (last != null && last.session == session && !last.token.isComplete()) {
				long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
				if (remaining <= 0) {
					return false;
				}
				last.token.waitForCompletion(remaining);
				if (!last.token.isComplete()) {
					return false;
				}
			}

			long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
			if (remaining <= 0) {
				return false;
			}
			IMqttToken token;
			try {
				token = session.unsubscribe(topicFilter);
			} catch (IllegalArgumentException e) {
				throw new TahuException(TahuErrorCode.INVALID_ARGUMENT, e);
			}
			token.waitForCompletion(remaining);
			if (!token.isComplete() || token.getException() != null) {
				return false;
			}
		} catch (MqttException e) {
			// The time ran out or the connection went: either way the MQTT Server has not answered
			logger.debug("{}: No answer from {} to the UNSUBSCRIBE on {}", getClientId(), mqttServerName, topicFilter,
					e);
			if (e.getCause() instanceof InterruptedException) {
				// The MQTT client wraps an interrupt of its wait and leaves the thread's flag cleared
				Thread.currentThread().interrupt();
			}
			return false;
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			return false;
		}

		subscriptions.remove(topicFilter);
		return true;
	}

	@Override
	public void connectionLost(Throwable cause) {
		logger.debug("{}: MQTT connectionLost() to {} :: {}", getClientId(), getMqttServerName(), getMqttServerUrl());
		if (logger.isTraceEnabled()) {
			if (client != null) {
				client.getDebug().dumpClientDebug();
			}
		}

		// reset the timers if needed
		if (getDisconnectTime() == null) {
			this.clearConnectTime();
			this.renewDisconnectTime();
			this.renewOfflineDate();
		}

		// Reset re-subscribed flag
		resubscribed = false;

		// Nothing confirmed on the lost connection carries over to the next one
		invalidateSubscriptions();

		if (cause != null) {
			// We don't need to see all of the connection lost callbacks for clients
			logger.debug("{}: Connection lost due to {}", getClientId(), cause.getMessage(), cause);
		}

		// Trigger the connection lost event on the callback client
		getCallback().connectionLost(getMqttServerName(), getMqttServerUrl(), getClientId(), cause);
	}

	@Override
	public void deliveryComplete(IMqttDeliveryToken token) {
		try {
			synchronized (lwtDeliveryLock) {
				if (lwtDeliveryToken != null && lwtDeliveryToken.getMessageId() == token.getMessageId()) {
					logger.info("{}: LWT Delivery complete for {}", getClientId(), token.getMessageId());
					lwtDeliveryToken = null;
				} else {
					logger.debug("{}: Delivery complete for {}", getClientId(), token.getMessageId());
				}
			}
		} catch (Throwable t) {
			logger.error("Failed to handle delivery complete for {}", token);
		} finally {
			synchronized (messageLock) {
				if (lockedMessageSet.remove(token.getMessageId())) {
					logger.trace("{}: Releasing permit - Available permits: {}", getClientId(),
							semaphore.availablePermits());
					semaphore.release();
				}
			}
		}
	}

	@Override
	public void messageArrived(String topic, MqttMessage mqttMessage) throws Exception {
		logger.debug("{}: MQTT message arrived on topic {}", getClientId(), topic);
		numMesgsArrived++;
		getCallback().messageArrived(getMqttServerName(), getMqttServerUrl(), getClientId(), topic, mqttMessage);
	}

	/**
	 * Attempt to connect the TahuClient
	 */
	public void connect() {
		connect(false);
	}

	/**
	 * Attempt to connect the TahuClient.
	 *
	 * @param deferredReplay true only for a replay armed by a connect that was refused during a teardown. That is
	 *        the one caller which must be abandoned if the application stopped auto reconnecting while the replay
	 *        was waiting - every other caller may legitimately connect with autoReconnect false.
	 */
	private void connect(boolean deferredReplay) {
		try {
			new URI(mqttServerUrl.getMqttServerUrl());
		} catch (Exception e) {
			logger.error("{}: Invalid MQTT Server URL: {}", getClientId(), mqttServerUrl.getMqttServerUrl());
			return;
		}

		/*
		 * Refused, not queued, while a disconnect is in flight. The teardown clears the client field before closing
		 * the Paho client, so between those two points isConnected() reports false while the old socket is still
		 * open - and a poll loop that reconnects on that would bring up a second session with the same client ID.
		 * The MQTT server then disconnects the older one and publishes its Will, landing a retained offline STATE on
		 * a session that has already announced itself.
		 *
		 * A refusal rather than a wait, deliberately. Callers that reconnect on a poll retry on their next tick,
		 * which is the ordering the lock used to give; waiting here would put this thread back into the cycle the
		 * teardown was restructured to break.
		 */
		logger.debug("{}: Starting new connect, autoReconnect: {}", getClientId(), autoReconnect);

		/*
		 * The previous session is detached under clientLock and closed after it is released, rather than by calling
		 * disconnect() from inside the lock. Monitors are reentrant, so a nested disconnect() would exit its own
		 * synchronized block with the lock still held by this frame - and closeDetachedSession() must not run that
		 * way. See the comment on that method.
		 */
		DetachedSession detached = null;
		boolean claimed = false;
		synchronized (clientLock) {
			logger.debug("{}: Got lock for new connect", getClientId());

			/*
			 * Deferred rather than dropped, and recorded under the same lock the gate is read under. A caller whose
			 * only reconnect trigger is one-shot - TahuHostCallback's connectionLost is exactly that, and
			 * HostApplication has no run loop behind it - would otherwise lose its single attempt and never return.
			 *
			 * The teardown replays it when its last claim is released, so there is nothing to poll and no deadline
			 * to expire. A teardown that never finishes leaves the client wedged for reasons no reconnect can fix.
			 */
			if (isDisconnectInProgress()) {
				logger.debug("{}: Deferring the connect - a disconnect is in progress", getClientId());
				deferredConnectPending = true;
				return;
			}

			/*
			 * The last chance to abandon a replay, and the only one taken under this lock. runPendingConnect() and
			 * its worker both test autoReconnect, but the worker's test is a few bytecodes ahead of this critical
			 * section - so a shutdown landing in that gap reached a connect with no autoReconnect gate of its own,
			 * because the getAutoReconnect() && state.inProgress() test below stops testing anything once the flag
			 * is false. Here the test and the connect it authorises are in one critical section, so nothing can
			 * interleave between them.
			 *
			 * Scoped to the replay, not unconditional. Connecting with autoReconnect false is a supported single
			 * attempt - ConnectRunnable implements it explicitly, and EdgeClient uses it to try each MQTT server
			 * definition once - so refusing every caller here would stop those clients connecting at all.
			 */
			if (deferredReplay && !autoReconnect) {
				logger.debug("{}: Dropping the deferred connect - the client is no longer auto reconnecting",
						getClientId());
				return;
			}

			try {
				// reset the timers if needed
				if (getDisconnectTime() == null) {
					this.clearConnectTime();
					this.renewDisconnectTime();
				}

				if (getAutoReconnect() && state.inProgress()) {
					logger.debug("{}: Connect attempt already in progress", getClientId());
					return;
				}

				teardownsInFlight.incrementAndGet();
				claimed = true;

				/*
				 * The LWT still publishes, but this does not wait under clientLock for its delivery confirmation.
				 * isLwtDeliveryComplete() polls for keepAlive * 4 quarter seconds - keepAlive seconds, 30 by default
				 * - and the confirmation it waits for arrives on Paho's callback thread, so every other operation on
				 * this client queues behind a reconnect for that long. BirthRecovery blocking there is one of the
				 * threads the wait needs.
				 *
				 * The death certificate is not sacrificed: closeDetachedSession() pays an unconditional second
				 * before it touches the socket, with the lock released, which is the same grace period the wait was
				 * providing. Callers that ask for a graceful disconnect still get the confirmed wait - only this
				 * pre-connect teardown of a session that is being replaced drops it.
				 */
				detached = detachSession(false, true, false);

				/*
				 * Armed here, under the lock that detached the old session, rather than after the close. detachSession
				 * clears it, and between that and re-acquiring the lock the client is null and nothing is in
				 * progress - so a second connect() passed every gate and started its own ConnectRunnable, leaving two
				 * live Paho clients for one client id and no reference to close one of them.
				 */
				state.setInProgress(true);
			} catch (Throwable t) {
				/*
				 * Only if this call actually took a claim. Anything above the increment can throw, and releasing
				 * then drives the count negative - which the correction in releaseTeardownClaim() resets to zero,
				 * clearing a claim another teardown is still holding.
				 */
				logger.error("{}: Error connecting", getClientId(), t);
				if (claimed) {
					releaseTeardownClaim();
					claimed = false;
				}
				return;
			}
		}

		try {
			closeDetachedSession(detached, 0, 0);
		} catch (Exception e) {
			logger.error("{}: Failed to close the previous session - continuing with the connect", getClientId(), e);
		} finally {
			if (claimed) {
				releaseTeardownClaim();
			}
		}

		synchronized (clientLock) {
			try {
				logger.debug("{}: Starting ConnectThread", getClientId());
				connectRunnable = new ConnectRunnable(this);
				connectRunnableThread = new Thread(connectRunnable);
				connectRunnableThread.start();
			} catch (Throwable t) {
				logger.error("{}: Error connecting", getClientId(), t);
			}
		}
	}

	public boolean isDisconnectInProgress() {
		return teardownsInFlight.get() > 0;
	}

	/**
	 * Attempt to disconnect the TahuClient.
	 * 
	 * @param retryConnect true if the client should attempt to reconnect.
	 */
	public void disconnect(long disconnectQuieseTime, long disconnectTimeout, boolean sendDisconnect,
			boolean waitForLwt) throws TahuException {
		this.disconnect(disconnectQuieseTime, disconnectTimeout, sendDisconnect, true, waitForLwt);
	}

	/**
	 * Attempt to disconnect the TahuClient.
	 * 
	 * @param retryConnect true if the client should attempt to reconnect.
	 */
	public void disconnect(long disconnectQuieseTime, long disconnectTimeout, boolean sendDisconnect,
			boolean publishLwt, boolean waitForLwt) throws TahuException {
		disconnectSession(null, disconnectQuieseTime, disconnectTimeout, sendDisconnect, publishLwt, waitForLwt);
	}

	/**
	 * Disconnects, optionally only if the live session is still the one the caller means to tear down.
	 *
	 * Split in two deliberately. Everything that names the session happens under {@link #clientLock}; the Paho close
	 * happens after it is released, because that call can wait without limit for a thread that needs the lock - see
	 * {@link #closeDetachedSession(DetachedSession, long, long)}.
	 *
	 * @param expected the session to tear down, or null to tear down whatever is live
	 * @return true if a session was detached, false if a different one is live
	 */
	private boolean disconnectSession(TahuMqttAsyncClient expected, long disconnectQuieseTime, long disconnectTimeout,
			boolean sendDisconnect, boolean publishLwt, boolean waitForLwt) throws TahuException {
		DetachedSession detached;

		/*
		 * One critical section for the identity check, the claim and the detach. Splitting them let the session
		 * change between the check and the teardown it authorises, so the check governed nothing. Only the Paho
		 * close runs with the lock released, because that is the part that can wait on the callback thread.
		 *
		 * The claim is tracked rather than inferred from reaching the finally. The early return happens before it is
		 * taken, so releasing unconditionally would clear a slot this call never claimed - and anything throwing
		 * between the claim and the close would leak one, wedging the gate shut for the life of the client. Both
		 * directions have been live defects here; the flag is what makes neither reachable.
		 */
		boolean claimed = false;
		try {
			synchronized (clientLock) {
				if (expected != null && client != expected) {
					logger.debug("{}: Not disconnecting - the session to tear down is no longer the live one",
							getClientId());
					return false;
				}

				teardownsInFlight.incrementAndGet();
				claimed = true;
				detached = detachSession(sendDisconnect, publishLwt, waitForLwt);

				// reset the timers if needed
				if (getDisconnectTime() == null) {
					this.clearConnectTime();
					this.renewDisconnectTime();
					this.renewOfflineDate();
				}
			}

			/*
			 * Before the close and outside clientLock. Before, because the point of confirming the death
			 * certificate is to know it left before the socket goes. Outside, because the confirmation arrives on
			 * Paho's callback thread by way of deliveryComplete(), and that thread needs clientLock.
			 *
			 * Still inside the teardown claim, which is what binds the wait to this session: while a claim is held
			 * isDisconnectInProgress() is true, so connect() defers rather than starting a ConnectRunnable, and no
			 * new session can be installed underneath it.
			 */
			if (detached != null && detached.awaitLwtDeliveryToken != null) {
				awaitLwtDelivery(detached.awaitLwtDeliveryToken);
			}

			closeDetachedSession(detached, disconnectQuieseTime, disconnectTimeout);
		} finally {
			if (claimed) {
				releaseTeardownClaim();
			}
		}

		return detached != null;
	}

	/**
	 * Drops any client left over from a previous attempt, before a new one is built.
	 *
	 * Split the same way {@link #detachSession} and {@link #closeDetachedSession} are, and for the same reason: the
	 * field is cleared under {@link #clientLock} and the Paho close runs with the lock released. This runs on
	 * connectRunnableThread, so CommsCallback.stop() takes its uncapped spin wait for Paho's callback thread - and
	 * that thread needs clientLock through three of the four callbacks it dispatches. Holding the lock across the
	 * close here is the same two party deadlock, on the path taken before every reconnect attempt.
	 */
	private void discardClientForReconnect() {
		TahuMqttAsyncClient closing;
		boolean wasConnected;
		synchronized (clientLock) {
			if (client == null) {
				return;
			}

			closing = client;
			wasConnected = client.isConnected();
			if (wasConnected) {
				shutdownConnectionMonitorThread();
			}

			// Cleared here so nothing can reach the client being closed, exactly as detachSession() does
			client = null;
		}

		try {
			if (wasConnected) {
				closing.disconnectForcibly(0, 1, false);
			}
			// closing.setCallback(null);
			closing.close();
		} catch (MqttException e) {
			logger.error("{}: Error while disconnecting client", getClientId(), e);
		}

		// Whatever a lost connection did not already hand back: nothing will send it once this client is gone
		handBackUnacknowledged(closing, "its MQTT client was replaced");
	}

	/**
	 * Gives the application the messages a session left unacknowledged, if it asked for them: the ones the session
	 * had sent, then the ones discarded from the publish buffer, which are the newer. Each is taken once, so the
	 * several ways a session can end never hand the same message back twice.
	 *
	 * Must be called without {@link #clientLock}, {@link #publishOrderLock} or {@link #messageLock}: the callback is
	 * the application's code. Calls are made one at a time, under {@link #handBackLock}.
	 *
	 * @param session the session that ended, or null to hand back only what the publish buffer discarded
	 */
	private void handBackUnacknowledged(TahuMqttAsyncClient session, String reason) {
		try {
			synchronized (handBackLock) {
				List<UnacknowledgedPublish> messages = new ArrayList<>();
				synchronized (publishOrderLock) {
					// Kept from an earlier discard first: a lost session's own sent messages are among them
					messages.addAll(discardedToHandBack);
					discardedToHandBack.clear();
					if (session != null) {
						// Under the lock a publish is noted under, so none is noted between the two
						List<UnacknowledgedPublish> sent = session.takeUnacknowledged();
						int at = 0;
						while (at < messages.size() && messages.get(at).isSent()) {
							at++;
						}
						messages.addAll(at, sent);
					}
					handBackRuns++;
				}
				if (messages.isEmpty()) {
					return;
				}

				UnacknowledgedPublishCallback handBackCallback = unacknowledgedPublishCallback;
				if (handBackCallback == null) {
					// The ones kept from the publish buffer were not counted as discarded when they were kept, and
					// now they are lost after all
					int neverSent = 0;
					for (UnacknowledgedPublish message : messages) {
						if (!message.isSent()) {
							neverSent++;
						}
					}
					synchronized (publishOrderLock) {
						publishBufferDiscardedMessageCount += neverSent;
					}
					logger.warn("{}: {} unacknowledged publishes are lost - {} and the callback for them has been "
							+ "removed", getClientId(), messages.size(), reason);
					return;
				}

				logger.info("{}: Handing back {} unacknowledged publishes - {}", getClientId(), messages.size(),
						reason);
				handBackCallback.publishesUnacknowledged(getMqttServerName(), getMqttServerUrl(), getClientId(),
						Collections.unmodifiableList(messages));
			}
		} catch (Throwable t) {
			// The callers are ending or starting a session, and neither may fail for the application's sake
			logger.error("{}: Failed to hand back unacknowledged publishes - {}", getClientId(), reason, t);
		}
	}

	/** Releases one teardown claim, and never takes the count below zero if a caller unbalances it. */
	private void releaseTeardownClaim() {
		int remaining = teardownsInFlight.decrementAndGet();
		if (remaining < 0) {
			logger.error("{}: Teardown claim released more often than it was taken - correcting", getClientId());
			teardownsInFlight.set(0);
			remaining = 0;
		}

		if (remaining == 0) {
			synchronized (clientLock) {
				// Re-tested under the lock: another teardown may have claimed while this one was releasing
				if (!isDisconnectInProgress()) {
					runPendingConnect();
				}
			}
		}
	}

	/**
	 * Runs a connect that was refused while a teardown held the gate, once the last teardown has finished.
	 *
	 * Called from {@link #releaseTeardownClaim()} with {@link #clientLock} held, so the pending flag is tested and
	 * cleared in the same critical section that {@link #connect()} sets it in - there is no window in which one
	 * observes the gate and the other observes the flag.
	 *
	 * On a worker rather than inline, for two reasons. The releasing thread can be Paho's callback thread, by way of
	 * EdgeClient disconnecting from messageArrived, and connect() there would hold clientLock across a Paho close
	 * inside the callback dispatch. And releaseTeardownClaim() is reached from connect()'s own finally, so running
	 * connect() inline would recurse through the application callback.
	 */
	private void runPendingConnect() {
		if (!deferredConnectPending) {
			return;
		}

		/*
		 * Refused if the client is being shut down. HostApplication.shutdown() clears autoReconnect and then
		 * disconnects, and a replay after that resurrects a session the application has finished with - republishing
		 * a retained online STATE for a host that is down, which every edge node bound to it would believe.
		 */
		if (!autoReconnect) {
			logger.debug("{}: Dropping the deferred connect - the client is not auto reconnecting", getClientId());
			deferredConnectPending = false;
			return;
		}

		deferredConnectPending = false;

		/*
		 * No dedupe against a worker that is already running. Suppressing a replay on the strength of another one
		 * being alive is how the mechanism this replaced lost connects - the live worker may itself be about to be
		 * refused, and then nothing is left armed. A replay that turns out to be redundant is refused by connect()'s
		 * own in-progress gate at the cost of one short lived thread, and the pending flag bounds how many can be
		 * armed at once.
		 *
		 * autoReconnect is re-read on the worker as well as here, and once more inside connect()'s critical section
		 * - connect(deferredReplay = true). The worker's read is the cheap early-out; the one under the lock is the
		 * one that closes the window, because between the worker's read and that critical section the application
		 * can still shut the client down completely.
		 */
		Thread worker = new Thread(() -> {
			if (!autoReconnect) {
				logger.debug("{}: Dropping the deferred connect - the client stopped auto reconnecting while it was "
						+ "pending", getClientId());
				return;
			}
			connect(true);
		}, "TahuDeferredConnect-" + getClientId().getMqttClientId());
		worker.setDaemon(true);
		worker.start();
	}

	/**
	 * Detaches the live session: stops the connection monitor, the connect runnable and the buffer drain, publishes
	 * the LWT if asked, and clears every field that names the session.
	 *
	 * The caller must hold {@link #clientLock}. Nothing here waits on another thread, and nothing here throws - the
	 * session is detached on every path, so a caller can rely on it being gone once this returns.
	 *
	 * @return the detached session for {@link #closeDetachedSession}, or null if there was no client
	 */
	private DetachedSession detachSession(boolean sendDisconnect, boolean publishLwt, boolean waitForLwt) {
		try {
			shutdownConnectionMonitorThread();
		} catch (Exception e) {
			logger.error("{}: Failed to shutdown connection monitor thread", getClientId());
		}

		try {
			if (connectRunnable != null && connectRunnableThread != null) {
				connectRunnable.stopConnectAttempts();
				connectRunnableThread.interrupt();
			}
		} catch (Exception e) {
			logger.error("{}: Failed to shut down the connect runnable", getClientId());
		}

		/*
		 * A replay armed for a session this is tearing down is not wanted. The intent is cancelled; the worker that
		 * would run it deliberately is not interrupted.
		 *
		 * Interrupting it cancels nothing - connect() never tests the interrupt flag, so a worker past the gate
		 * connects regardless - and on the replay path the thread it interrupts is this one, because the worker runs
		 * connect() and connect() calls this method. Everything left in the teardown from that point is a timed
		 * wait: the pre-LWT drain returns at its first sleep, and closeDetachedSession() skips the unconditional
		 * second that gives the LWT time to reach the server before the socket goes. connect() gives up waiting for
		 * the LWT acknowledgement on the strength of that second, so self-interrupting leaves it with no cover.
		 *
		 * What actually stops a replay landing after a shutdown is this flag plus the autoReconnect re-check the
		 * worker makes immediately before it connects.
		 */
		deferredConnectPending = false;

		// A session being torn down has nothing confirmed, and a SUBACK still in flight for it must not publish a BIRTH
		invalidateSubscriptions();

		try {
			if (client == null) {
				logger.debug("{}: Disconnect: Client is already null", getClientId());

				/*
				 * The drain thread is started by connect() before the Paho client is built, so a disconnect with no
				 * client still has one to stop. Without this it would be left running with no owner, holding its
				 * TahuClient and everything queued in its buffer from garbage collection - the same orphan that any
				 * teardown bypassing disconnect() leaves behind.
				 */
				shutdownPublishBufferDrainThreadQuietly();
				return null;
			}

			boolean sendDisconnectPacket = sendDisconnect;
			IMqttDeliveryToken awaitLwtDeliveryToken = null;
			/*
			 * Give the buffer a bounded chance to drain BEFORE the LWT, so the LWT can go out inline at its
			 * configured QoS and be acknowledged. The drain thread is still running at this point; it is stopped
			 * below, after the LWT.
			 *
			 * Guarded on isConnected() and nothing else. With the socket already down the wait cannot succeed - the
			 * drain declines to publish while the client is disconnected, so the poll ran to the deadline and
			 * publishLwt() then skipped the LWT anyway, measured at 2011ms of dead time on the path connect() takes
			 * before every reconnect attempt.
			 *
			 * Deliberately NOT also scoped to publishLwt. shutdownPublishBufferDrainThreadQuietly() below runs on
			 * every disconnect and discards the buffer unconditionally, so a still-connected client disconnecting
			 * with publishLwt=false would lose an accepted backlog with no chance to flush it - and publish()
			 * returning null told those callers the messages were queued, not lost. The LWT is the reason the wait
			 * happens first, not the reason it happens.
			 *
			 * This still runs under clientLock, and it waits for a permit that only deliveryComplete() returns. It is
			 * not safe by virtue of any lock discipline here - the callback thread can be blocked on a lock this
			 * client knows nothing about, in the embedder - so the wait itself gives up as soon as it sees no
			 * progress rather than relying on who is waiting.
			 */
			if (client.isConnected()) {
				awaitPublishBufferDrained(LWT_DRAIN_TIMEOUT);
			}

			if (publishLwt) {
				/*
				 * A failed LWT publish must not abort the disconnect - the session has to come down either way.
				 *
				 * Published here, under clientLock, and confirmed by disconnectSession() after the lock is
				 * released. isLwtDeliveryComplete() polls for keepAlive * 4 quarter seconds - keepAlive seconds,
				 * 30 by default - for a confirmation that arrives on Paho's callback thread, and that thread needs
				 * clientLock for connectComplete. Waiting here held the lock for the whole of it and blocked one of
				 * the threads the wait depends on. Same split as the Paho close: the part that can wait on the
				 * callback thread runs with the lock released.
				 */
				try {
					/*
					 * The token this call published, not whatever the field holds. The finally below clears
					 * lwtDeliveryToken on every path out, so a token captured from the field was already null by the
					 * time disconnectSession() came to wait on it - and the wait returned on its first comparison,
					 * logging a confirmation it never obtained. Taking the token from the publish keeps it out of
					 * reach of the field's lifecycle entirely, and means a call that published nothing has nothing
					 * to wait on rather than a stale token from an earlier session.
					 */
					IMqttDeliveryToken published = this.publishLwtNow(false);

					/*
					 * Only an acknowledgeable certificate is worth waiting for. lwtPublishSucceeded is false when the
					 * publish went out downgraded to QoS 0, and the block below suppresses the clean DISCONNECT on
					 * that same flag - so without this gate the code refuses to send a DISCONNECT because the
					 * certificate carries no guarantee, then waits keepAlive seconds for a confirmation of it.
					 *
					 * Waiting on a QoS 0 token is worse than pointless. Paho marks such a token pendingComplete on
					 * write but assigns completed - what isComplete() returns - only in Token.notifyComplete(),
					 * reached for a QoS 0 publish solely through CommsCallback's completion queue, on the callback
					 * thread. The downgrade happens precisely when the in-flight window is exhausted or the buffer is
					 * non-empty, and both clear only through deliveryComplete() on that same thread: the state that
					 * causes the downgrade is the state in which the token cannot complete.
					 *
					 * lwtQoS is tested as well as the flag. A client configured with lwtQoS == 0 never enters
					 * publishLwtAtQos0(), so lwtDowngradedToQos0 stays false and lwtPublishSucceeded stays true - the
					 * flag alone would let a QoS 0 token through on the one path that never downgraded at all.
					 */
					if (waitForLwt && lwtPublishSucceeded && lwtQoS > MqttOperatorDefs.QOS0) {
						awaitLwtDeliveryToken = published;
					}
				} catch (Exception e) {
					logger.error("{}: Failed to publish the LWT during disconnect - continuing", getClientId(), e);
				}
			}

			/*
			 * Last resort. No acknowledged death certificate was published: either every attempt failed, or it went
			 * out downgraded to QoS 0 and carries no guarantee. A clean DISCONNECT would tell the MQTT server we left
			 * gracefully and suppress the Will, leaving subscribers with nothing better than that unacknowledged
			 * publish - so drop the connection instead and let the server publish the Will it already holds from
			 * connect(). That Will is QoS 1 and retained, so it is strictly the stronger of the two, and an identical
			 * retained payload arriving twice is harmless.
			 *
			 * Deliberately outside 'if (publishLwt)'. A caller can publish the death certificate itself through
			 * publishLwt() - typically before unsubscribing, so nothing arrives after it - and then disconnect with
			 * publishLwt=false so it is not sent twice. lwtPublishSucceeded still holds the verdict on that earlier
			 * attempt, and it is no less final for having been made by the caller: inside the block, a failed
			 * explicit LWT was followed by a clean DISCONNECT, and subscribers got neither the certificate nor the
			 * Will. With no attempt this session the flag is true, so a disconnect that never published an LWT
			 * still sends its DISCONNECT.
			 */
			if (sendDisconnectPacket && !lwtPublishSucceeded) {
				logger.warn("{}: No acknowledged LWT was published on {} - closing without a DISCONNECT so the MQTT "
						+ "server publishes the Will instead", getClientId(), lwtTopic);
				sendDisconnectPacket = false;
			}

			/*
			 * Deliberately AFTER the LWT and BEFORE the client is closed. The drain thread has to be alive for a
			 * buffered LWT to reach the MQTT server at all, and dead before the client is closed, or it publishes
			 * into a client that is going away. It also clears the buffer, so anything still queued at this point is
			 * discarded and counted by getPublishBufferDiscardedMessageCount().
			 */
			shutdownPublishBufferDrainThreadQuietly();
			DetachedSession detached = new DetachedSession(client, sendDisconnectPacket, awaitLwtDeliveryToken);
			client = null;
			return detached;
		} finally {
			/*
			 * On every path out, including the one that found no client to detach.
			 *
			 * In a finally so the session is detached even if the LWT path fails unexpectedly - a caller that has
			 * been told the session is gone must not find it still installed.
			 *
			 * And on the no-client path because a connect attempt that is still building its client has
			 * state.inProgress() true with the field still null. This method has just stopped that attempt, so
			 * nothing is in progress any more; leaving the flag set asserted otherwise, and the thread that would
			 * have cleared it was the one being stopped. Every later connect() was then refused at the
			 * autoReconnect gate for the life of the client. connect() re-arms the flag immediately after this
			 * returns, under the same lock, so the extra clear cannot open a window there.
			 */
			state.setInProgress(false);
			lwtDeliveryToken = null;
			/*
			 * The LWT verdict belongs to the session it was reached in. Left set, a failure from this session would
			 * withhold the DISCONNECT on a later session's disconnect that published no LWT at all.
			 */
			lwtPublishSucceeded = true;
			// Reset re-subscribed flag
			resubscribed = false;
		}
	}

	/**
	 * Closes a session detached by {@link #detachSession}. <b>Must be called with {@link #clientLock} released.</b>
	 *
	 * Paho's CommsCallback.stop() takes a shortcut only for its own callback thread; every other caller spin waits,
	 * with no cap, until that thread leaves its run loop. Three of the four callbacks dispatched on that thread need
	 * clientLock - connectComplete directly, messageArrived and connectionLost through the application callback - so
	 * holding the lock across this call is a two party deadlock with no timeout on either side.
	 */
	private void closeDetachedSession(DetachedSession detached, long disconnectQuieseTime, long disconnectTimeout)
			throws TahuException {
		if (detached == null) {
			// No session to close, but the disconnect may still have emptied the publish buffer
			handBackUnacknowledged(null, "the client disconnected");
			return;
		}

		if (Thread.holdsLock(clientLock)) {
			/*
			 * A tripwire rather than a recovery. There is nothing useful to do here, but the deadlock this guards
			 * against is silent and permanent, so a caller that gets the locking wrong should say so in the log
			 * rather than hang without explanation.
			 */
			logger.error("{}: Closing a detached session while holding clientLock - this can deadlock against Paho's "
					+ "callback thread", getClientId());
		}

		// FIXME - remove This sleep is necessary due to:
		// https://github.com/eclipse/paho.mqtt.java/issues/850
		try {
			Thread.sleep(1000L);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}

		try {
			logger.debug("{}: Disconnecting...", getClientId());
			detached.client.disconnectForcibly(disconnectQuieseTime, disconnectTimeout, detached.sendDisconnectPacket);
			logger.debug("{}: Done disconecting", getClientId());
			detached.client.close();
			logger.debug("{}: Client closed", getClientId());
		} catch (MqttException e) {
			throw new TahuException(TahuErrorCode.INTERNAL_ERROR, e);
		} finally {
			// After the close, which may have waited for some of them to be acknowledged
			handBackUnacknowledged(detached.client, "the client disconnected");
		}
	}

	/**
	 * A session that has been detached under clientLock and still needs its Paho client closed outside it.
	 *
	 * awaitLwtDeliveryToken is the death certificate this teardown published, when the caller asked for its
	 * delivery to be confirmed. It travels with the session for the same reason the client does: confirming it
	 * means waiting on Paho's callback thread, which cannot be done holding clientLock.
	 */
	private static final class DetachedSession {

		private final TahuMqttAsyncClient client;
		private final boolean sendDisconnectPacket;
		private final IMqttDeliveryToken awaitLwtDeliveryToken;

		private DetachedSession(TahuMqttAsyncClient client, boolean sendDisconnectPacket,
				IMqttDeliveryToken awaitLwtDeliveryToken) {
			this.client = client;
			this.sendDisconnectPacket = sendDisconnectPacket;
			this.awaitLwtDeliveryToken = awaitLwtDeliveryToken;
		}
	}

	/**
	 * Waits out the configured random startup delay, if there is one.
	 *
	 * Called with no lock held, and deliberately not from inside {@link #attemptConnect}: both of that method's
	 * callers already hold {@link #clientLock} across the call, so a sleep anywhere inside it holds the lock for
	 * the whole delay. RandomStartupDelay is configured in milliseconds and exists to stagger a fleet, so it is
	 * meant to be long - long enough that every publish, teardown and connectComplete on this client would queue
	 * behind a timer, and disconnect() with it.
	 *
	 * The delay is drawn fresh on each call rather than once per client, and this keeps that: clients sharing a
	 * connect retry interval come back from a common outage in lockstep, and only new jitter re-scatters them.
	 *
	 * Taken before the already-connected check rather than after it, which is the one behavioural change. The cost
	 * is a delay paid on an attempt that then finds itself connected; the alternative is to check, release, sleep
	 * and re-acquire, which splits the check from the connect it authorises.
	 */
	private void awaitRandomStartupDelay() {
		if (randomStartupDelay == null || !randomStartupDelay.isValid()) {
			return;
		}

		long randomDelay = randomStartupDelay.getRandomDelay();
		logger.debug("{}: Waiting random delay of {} ms before reconnect attempt", getClientId(), randomDelay);
		try {
			Thread.sleep(randomDelay);
		} catch (InterruptedException e) {
			/*
			 * Restored and swallowed, as it was when this sat inside attemptConnect. The caller goes on to attempt
			 * the connect; changing that to give up is a separate question from where the sleep happens.
			 */
			Thread.currentThread().interrupt();
			logger.warn("{}: Sleep interrupted", getClientId(), e);
		}
	}

	/*
	 * Attempt to connect.
	 */
	private IMqttToken attemptConnect(TahuMqttAsyncClient client, MqttConnectOptions options, String ctx)
			throws MqttSecurityException, MqttException {
		synchronized (clientLock) {
			if (isConnected()) {
				logger.trace("{} is already connected - not trying again", getClientId());
				return null;
			}

			logger.debug("{}: Attempting {} to {}", getClientId(), ctx, getMqttServerUrl());
			logger.trace("{}: Thread {} :: {}", getClientId(), Thread.currentThread().getName(),
					Thread.currentThread().getId());

			// Make the call to connect (this is asynchronous)
			return client.connect(options, ctx, new IMqttActionListener() {

				@Override
				public void onSuccess(IMqttToken token) {
					logger.info("{}: {} succeeded", getClientId(), token.getUserContext());
					state.setInProgress(false);
				}

				@Override
				public void onFailure(IMqttToken token, Throwable throwable) {
					logger.warn("{}: {} failed due to {}", getClientId(), token.getUserContext(),
							throwable != null ? throwable.getMessage() : "?", throwable);
					logger.warn("{}: MQTT Client details: {}", getClientId(), getTahuClientDetails());
					state.setInProgress(false);
				}

				private String getTahuClientDetails() {
					StringBuilder sb = new StringBuilder();
					sb.append("MQTT Server Name = ").append(mqttServerName).append(" :: ");
					sb.append("MQTT Server URL = ").append(mqttServerUrl).append(" :: ");
					sb.append("MQTT Client ID = ").append(clientId).append(" :: ");
					sb.append("Using Birth = ").append(birthTopic == null || birthTopic.isEmpty() ? "false" : "true")
							.append(" :: ");
					sb.append("Using LWT = ").append(lwtTopic == null || lwtTopic.isEmpty() ? "false" : "true");
					return sb.toString();
				}
			});
		}
	}

	/**
	 * A class for tracking the connect in-progress state.
	 */
	private class ConnectingState {

		private boolean inProgress = false;

		protected void setInProgress(boolean inProgress) {
			this.inProgress = inProgress;
		}

		protected boolean inProgress() {
			return this.inProgress;
		}
	}

	/**
	 * The callback installed on each Paho client, binding it to the session it reports for.
	 *
	 * Paho's connectionLost() does not say which client lost its connection, and this TahuClient builds a new Paho
	 * client for every session. Wrapping each one is what lets the lost-session cleanup act on that session alone -
	 * everything else is delegated unchanged.
	 */
	private class SessionCallback implements MqttCallbackExtended {

		private final TahuMqttAsyncClient session;
		private final MqttCallback delegate;

		private SessionCallback(TahuMqttAsyncClient session, MqttCallback delegate) {
			this.session = session;
			this.delegate = delegate;
		}

		@Override
		public void connectionLost(Throwable cause) {
			// A session its retry loop is still connecting keeps its drain - the loop reconnects this same client
			if (retryLoopSession != session) {
				shutdownPublishBufferDrainForLostSession(session);
			}
			/*
			 * Before the application hears of the loss, so it has these before it connects again. Left alone only
			 * when this same MQTT client is about to be reconnected with its session kept: it then sends them again
			 * itself, and handing them back as well would publish each twice. With Clean Session on it has already
			 * dropped them.
			 */
			if (cleanSession || retryLoopSession != session) {
				handBackUnacknowledged(session, "the connection was lost");
			}
			delegate.connectionLost(cause);
		}

		@Override
		public void messageArrived(String topic, MqttMessage message) throws Exception {
			delegate.messageArrived(topic, message);
		}

		@Override
		public void deliveryComplete(IMqttDeliveryToken token) {
			session.acknowledged(token);
			delegate.deliveryComplete(token);
		}

		@Override
		public void connectComplete(boolean reconnect, String serverURI) {
			if (delegate instanceof MqttCallbackExtended) {
				((MqttCallbackExtended) delegate).connectComplete(reconnect, serverURI);
			}
		}
	}

	/**
	 * A Runnable implementation for connecting the client to a broker. Will continue to attempt to connect on failure
	 * until the client is disconnected (setting the keepConnected flag to false).
	 */
	protected class ConnectRunnable implements Runnable {

		private MqttCallback callback;

		private boolean attemptConnects = true;

		public ConnectRunnable(final MqttCallback callback) {
			this.callback = callback;
		}

		public void stopConnectAttempts() {
			attemptConnects = false;
		}

		@Override
		public void run() {
			// ensure we are disconnected and null
			discardClientForReconnect();

			try {
				// Reset re-subscribed flag
				resubscribed = false;

				if (connectOptions == null) {
					connectOptions = new MqttConnectOptions();
				}
				connectOptions.setMqttVersion(MqttConnectOptions.MQTT_VERSION_3_1_1);
				connectOptions.setCleanSession(cleanSession);
				connectOptions.setConnectionTimeout(30);
				if (getUsername() != null && !getUsername().trim().isEmpty()) {
					logger.debug("{}: Setting username to {}", getClientId(), getUsername());
					connectOptions.setUserName(getUsername());
				}
				if (getPassword() != null && !getPassword().trim().isEmpty()) {
					logger.debug("{}: Setting password to ****", getClientId());
					connectOptions.setPassword(getPassword().toCharArray());
				}
				connectOptions.setKeepAliveInterval(keepAlive);
				if (lwtTopic != null) {
					if (useSparkplugStatePayload) {
						ObjectMapper mapper = new ObjectMapper();
						lastStateDeathPayloadTimestamp = new Date().getTime();
						StatePayload statePayload = new StatePayload(false, lastStateDeathPayloadTimestamp);
						logger.debug("{}: Setting Sparkplug WILL on {} with retain={} and payload={}", getClientId(),
								lwtTopic, lwtRetain, statePayload);
						byte[] payload = mapper.writeValueAsString(statePayload).getBytes();
						connectOptions.setWill(lwtTopic, payload, MqttOperatorDefs.QOS1, lwtRetain);
					} else {
						logger.debug("{}: Setting WILL on {} with retain={}", getClientId(), lwtTopic, lwtRetain);
						connectOptions.setWill(lwtTopic, lwtPayload, MqttOperatorDefs.QOS1, lwtRetain);
					}
				}
				logger.trace("Setting max in-flight messages to {} ({} in the MQTT client, the rest reserved for QoS 0)",
						getMaxInflightMessages(), getPahoMaxInflight());
				connectOptions.setMaxInflight(getPahoMaxInflight());
				synchronized (messageLock) {
					semaphore = new Semaphore(getMaxInflightMessages(), true);
					lockedMessageSet = ConcurrentHashMap.newKeySet();
				}
				PublishBufferDrain drain = startPublishBufferDrainThread();
				// Anything the last session left in the buffer, before there is a new session to publish on
				handBackUnacknowledged(null, "a new connection is being made");

				// Create the client instance
				logger.info("{}: Creating the MQTT Client to {} on thread {}", getClientId(), getMqttServerUrl(),
						Thread.currentThread().getName());

				/*
				 * Under clientLock, because this was the one write to the field that was not - and a teardown that
				 * checks the client's identity and then acts on it cannot be made atomic against a writer that
				 * ignores the lock, however few acquisitions the teardown uses. The callback is set inside the same
				 * block so no reader can see a client without one. The connect itself stays outside: it is network
				 * work and must not be done holding this lock.
				 */
				TahuMqttAsyncClient session;
				synchronized (clientLock) {
					session = new TahuMqttAsyncClient(getMqttServerUrl().toString(), getClientId().toString(), null);
					session.setCallback(new SessionCallback(session, callback));
					client = session;
				}

				// Outside clientLock so publishOrderLock is never taken inside it. Nothing can lose this session
				// before the bind, because it is not connected until this thread connects it below.
				bindPublishBufferDrain(drain, session);
				IMqttToken connectToken = null;

				// A time stamp to track the current attempt in case the underlying client is stuck attempting forever
				long attemptTimestamp = System.currentTimeMillis();

				if (autoReconnect) {
					retryLoopSession = session;
					try {
						while (!isConnected() && attemptConnects) {
							try {
								// Inside the loop, outside the lock: once per attempt, as before, but without
								// holding clientLock for the length of it
								awaitRandomStartupDelay();

								synchronized (clientLock) {
									if (!attemptConnects) {
										logger.info("{}: No longer attempting to connect", getClientId());
										state.setInProgress(false);
										return;
									}

									connectToken = attemptConnect(client, connectOptions, "connect with retry");

									// Update time stamp for current attempt
									attemptTimestamp = System.currentTimeMillis();
								}

								// Sleep for the connect retry interval
								Thread.sleep(getConnectRetryInterval());
							} catch (InterruptedException ie) {
								Thread.currentThread().interrupt();
								logger.info("{}: Connect thread {} interrupted - giving up",
										Thread.currentThread().getName(), getClientId());
								return;
							} catch (MqttException e) {
								if (e.getReasonCode() == MqttException.REASON_CODE_CONNECT_IN_PROGRESS) {
									if (connectToken != null) {
										logger.debug("{}: Still trying to connect - isComplete? {}, sessionPresent? {}",
												getClientId(), connectToken.isComplete(),
												connectToken.getSessionPresent());
									} else {
										logger.debug("{}: Still trying to connect", getClientId());
									}

									// Check if the connect attempt has timed out
									if (System.currentTimeMillis() - attemptTimestamp > connectAttemptTimeout) {
										synchronized (clientLock) {
											// Forcibly close the client
											logger.warn("{}: Connect attempt has timed out - forcing close",
													getClientId());
											client.close(true);
										}
									} else {
										Thread.sleep(500);
									}
								} else {
									logger.debug("{}: Unable to connect due to {}, next connect attempt in {} ms",
											getClientId(), e.getMessage(), getConnectRetryInterval());
									Thread.sleep(getConnectRetryInterval());
								}
							}
						}

						logger.info("{}: MQTT Client connected to {} on thread {}", getClientId(), getMqttServerUrl(),
								Thread.currentThread().getName());
						state.setInProgress(false);
					} catch (InterruptedException ie) {
						Thread.currentThread().interrupt();
						logger.info("{}: Connect thread 2 interrupted - giving up", getClientId());
						state.setInProgress(false);
						return;
					} catch (Throwable throwable) {
						logException(
								"Error while attempting connect (with autoReconnect=true) to " + getMqttServerUrl(),
								throwable);
						state.setInProgress(false);
						if (autoReconnect && !isConnected() && attemptConnects) {
							attemptRecovery();
						}
					} finally {
						/*
						 * Cleared before the check, so a loss reported from here on stops the drain itself. A session
						 * that is not connected now was lost, or never connected before the loop gave up, and nothing
						 * will reconnect it - its drain must not outlive it. The identity check in the stop leaves a
						 * drain alone once a newer session has taken it over.
						 */
						if (retryLoopSession == session) {
							retryLoopSession = null;
						}
						if (!session.isConnected()) {
							shutdownPublishBufferDrainForLostSession(session);
							// Nothing will reconnect this client now, so nothing will send what it still holds
							handBackUnacknowledged(session, "its connect attempts ended");
						}
					}
				} else {
					try {
						awaitRandomStartupDelay();

						synchronized (clientLock) {
							if (!attemptConnects) {
								logger.info("{}: No longer attempting to connect", getClientId());
								state.setInProgress(false);
								return;
							}

							// Attempt to connect
							attemptConnect(client, connectOptions, "connect");
						}
					} catch (Throwable throwable) {
						logException(
								"Error while attempting connect (with autoReconnect=false) to " + getMqttServerUrl(),
								throwable);
					}
				}
			} catch (Exception e) {
				logger.error("{}: Error while connecting client", getClientId(), e);
				state.setInProgress(false);
				if (autoReconnect && !isConnected() && attemptConnects) {
					attemptRecovery();
				}
			}
		}
	}

	private void attemptRecovery() {
		logger.warn("{}: Connect failed - retrying", getClientId());
		try {
			if (randomStartupDelay != null && randomStartupDelay.isValid()) {
				long randomDelay = randomStartupDelay.getRandomDelay();
				logger.info("{}: Sleeping {} before reconnect attempt", getClientId(), randomDelay);
				Thread.sleep(randomDelay);
			} else {
				Thread.sleep(getConnectRetryInterval());
			}
		} catch (InterruptedException ie) {
			Thread.currentThread().interrupt();
			logger.warn("{}: InterruptedException while preparing to reconnect", getClientId(), ie);
			return;
		}
		if (autoReconnect) {
			connect();
		} else {
			logger.warn("{}: AutoReconnect canceled - No longer going to retry", getClientId());
			return;
		}
	}

	private class AsyncPublisher implements Runnable {

		private String topic;
		private byte[] payload;
		private int qos;
		private boolean retained;

		// Retry params
		private boolean retry = false;
		private long retryDelay;
		private int numAttempts;

		public AsyncPublisher(String topic, byte[] payload, int qos, boolean retained, boolean retry, long retryDelay,
				int numAttempts) {
			this.topic = topic;
			this.payload = payload;
			this.qos = qos;
			this.retained = retained;
			this.retry = retry;
			this.retryDelay = retryDelay;
			this.numAttempts = numAttempts;
		}

		@Override
		public void run() {
			try {
				if (retry) {
					/*
					 * Stops at the first attempt the client accepts, which is what makes this a retry rather than a
					 * repeat. publishOrBuffer() accepts a message either by sending it or by queueing it, and a
					 * queued message is already on its way - resubmitting then appends a second copy of the same
					 * message to the buffer, and every further attempt appends another. Only an outright rejection,
					 * which today means the buffer is at capacity, is worth another attempt.
					 */
					boolean accepted = false;
					for (int i = 0; i < numAttempts && !accepted; i++) {
						if (client == null || !client.isConnected()) {
							Thread.sleep(retryDelay);
						} else {
							accepted = handlePublish();
							if (!accepted && i < numAttempts - 1) {
								// The retry budget has to span time to be worth anything - a rejection is a full
								// buffer, and back-to-back attempts give it no chance to drain. Not after the last
								// attempt, which has nothing left to wait for.
								Thread.sleep(retryDelay);
							}
						}
					}

					if (!accepted) {
						logger.error("{}: Failed to publish message on {} after {} attempts", getClientId(), topic,
								numAttempts);
						throw new TahuException(TahuErrorCode.INTERNAL_ERROR,
								"Failed to publish message on " + topic + " after " + numAttempts + " attempts");
					}
				} else {
					if (client == null) {
						throw new TahuException(TahuErrorCode.INTERNAL_ERROR, "MQTT client is null");
					} else if (client.isConnected()) {
						handlePublish();
					} else {
						throw new TahuException(TahuErrorCode.INTERNAL_ERROR, "MQTT client not connected");
					}
				}
			} catch (Exception e) {
				logger.error("{}: Failed to publish", getClientId(), e);
			}
		}

		/**
		 * @return true if the client took responsibility for the message - either sent inline or queued in the
		 *         publish buffer, which {@link #publish(String, byte[], int, boolean)} signals with a null token -
		 *         queued rather than lost. False only if it was rejected outright and nothing holds it, which is the
		 *         one outcome worth another attempt.
		 */
		private boolean handlePublish() throws Exception {
			try {
				// Same path as publish() so async publishes cannot jump ahead of anything already buffered
				publishOrBuffer(topic, payload, qos, retained, true);
				return true;
			} catch (TahuException e) {
				// Logged rather than rethrown: the caller is on another thread and has nothing to catch it
				logger.error("{}: Failed to publish on {} - {}", getClientId(), topic, e.getMessage());
				return false;
			}
		}
	}

	private void shutdownConnectionMonitorThread() {
		if (connectionMonitorThread == null) {
			logger.debug("{}: Not shutting down ConnectionMonitorThread - its null", getClientId());
			return;
		}
		if (connectionMonitorThread.isAlive()) {
			logger.debug("{}: Shutting down ConnectionMonitorThread", getClientId());
			connectionMonitorThread.shutdown();
			connectionMonitorThread = null;
		} else {
			logger.debug("{}: Not shutting down ConnectionMonitorThread - its not alive", getClientId());
		}
	}

	private class ConnectionMonitorThread extends Thread {
		private ConnectionMonitor connectionMonitor;

		public ConnectionMonitorThread(ConnectionMonitor connectionMonitor) {
			super(connectionMonitor);
			this.connectionMonitor = connectionMonitor;
		}

		public void shutdown() {
			connectionMonitor.setKeepRunning(false);
			this.interrupt();
		}
	}

	private class ConnectionMonitor implements Runnable {

		private final TahuMqttAsyncClient monitoredClient;
		private final MqttClientId monitoredClientId;
		private boolean keepRunning = true;

		public ConnectionMonitor(TahuMqttAsyncClient client, MqttClientId clientId) {
			this.monitoredClient = client;
			this.monitoredClientId = clientId;
		}

		public void setKeepRunning(boolean keepRunning) {
			this.keepRunning = keepRunning;
		}

		public void run() {
			try {
				int connectionLostCounter = 0;
				while (keepRunning) {
					synchronized (clientLock) {
						if (monitoredClient != null) {
							if (!monitoredClient.isConnected()) {
								if (state.inProgress()) {
									logger.debug("{}: ConnectionMonitor - Attempting to connect", monitoredClientId);
									connectionLostCounter = 0;
								} else {
									logger.debug("{}: ConnectionMonitor - Not connected, incrementing counter",
											monitoredClientId);
									connectionLostCounter++;
								}
							} else {
								logger.trace("{}: ConnectionMonitor - Already connected", monitoredClientId);
								connectionLostCounter = 0;
							}
						} else {
							logger.debug("{}: ConnectionMonitor - Client is null - Uncaught connectionLost",
									getClientId());
							connectionLostCounter = 5;
						}
					}

					if (connectionLostCounter == 5 && callback != null) {
						callback.connectionLost(mqttServerName, mqttServerUrl, monitoredClientId,
								new Throwable(monitoredClientId + ": Uncaught paho disconnect"));
					}

					try {
						Thread.sleep(DEFAULT_CONNECT_MONITOR_INTERVAL);
					} catch (InterruptedException ie) {
						Thread.currentThread().interrupt();
						logger.debug("{}: ConnectionMonitor interrupted", monitoredClientId);
					}
				}
			} catch (Exception e) {
				logger.error("{}: ConnectionMonitor failed to keep running", monitoredClientId, e);
			}
		}
	}

	@Override
	public void connectComplete(boolean reconnect, String serverURI) {

		// Check if we are in the process of disconnecting
		if (isDisconnectInProgress()) {
			logger.warn("{}: Ignoring connect complete to {}, disconnect in progress", getClientId(), serverURI);
			// This potentially prevents a deadlock situation upon synchronizing on the clientLock below if a disconnect
			// is in progress and waiting on the client.disconnect() call
			return;
		}

		boolean confirmedOnConnect = false;
		synchronized (clientLock) {
			if (reconnect) {
				logger.debug("{}: SUCCESSFULLY RECONNECTED to {}", getClientId(), getMqttServerUrl());
			}

			if (autoReconnect) {
				if (connectionMonitorThread == null || !connectionMonitorThread.isAlive()) {
					connectionMonitorThread = new ConnectionMonitorThread(new ConnectionMonitor(client, getClientId()));
					connectionMonitorThread.start();
				}
			}

			// The client is connected - renew online date, renew the connect time, clear disconnect time
			this.renewOnlineDate();
			this.renewConnectTime();
			this.clearDisconnectTime();

			logger.info("{}: Connected to {}", getClientId(), getMqttServerUrl());

			// A new connection - nothing on it has been confirmed yet, whatever an earlier one achieved
			final long generation = connectGeneration.incrementAndGet();

			// Call connectComplete() with the callback
			getCallback().connectComplete(reconnect, getMqttServerName(), getMqttServerUrl(), getClientId());

			// Subscribe (or re-subscribe)
			if (!subscriptions.isEmpty()) {
				// Build up the arrays of topics and QoS levels
				int totalCount = subscriptions.size();
				int subscribedCount = 0;
				ArrayList<String> topicsList = new ArrayList<String>(subscriptions.keySet());

				// One per SUBACK still to arrive. The last one to arrive granted confirms the connection.
				final AtomicInteger pendingSubAcks =
						new AtomicInteger((totalCount + maxTopicsPerSubscribe - 1) / maxTopicsPerSubscribe);

				while (subscribedCount < totalCount) {
					int topicsRemaining = totalCount - subscribedCount;
					// Don't attempt to publish more that the max topics per subscribe
					int size = topicsRemaining > maxTopicsPerSubscribe ? maxTopicsPerSubscribe : topicsRemaining;

					String[] topics = new String[size];
					int[] qosLevels = new int[size];

					for (int i = 0; i < size; i++) {
						String topic = topicsList.get(i + subscribedCount);
						topics[i] = topic;
						qosLevels[i] = subscriptions.get(topic);
					}

					String topicStr = Arrays.toString(topics);
					String qosStr = Arrays.toString(qosLevels);
					logger.debug("{}: server {} - Attempting to subscribe on topic {} with QoS={}", getClientId(),
							getMqttServerName(), topicStr, qosStr);
					try {
						client.subscribe(topics, qosLevels, null, new IMqttActionListener() {
							@Override
							public void onSuccess(IMqttToken asyncActionToken) {
								int[] grantedQos = asyncActionToken.getGrantedQos();
								if (isGranted(grantedQos, qosLevels.length)) {
									logger.debug("{}: server {} - Successfully subscribed on {} on QoS={}",
											getClientId(), getMqttServerName(), topicStr, qosStr);
									if (pendingSubAcks.decrementAndGet() == 0) {
										onSubscriptionsConfirmed(generation);
									}
								} else {
									try {
										String grantedQosStr = Arrays.toString(grantedQos);
										logger.error("{}: server {} - Failed subscribe on {} granted QoS {} != {}",
												getClientId(), getMqttServerName(), topicStr, qosStr, grantedQosStr);

										// FIXME - remove This sleep is necessary due to:
										// https://github.com/eclipse/paho.mqtt.java/issues/850
										Thread.sleep(1000);

										/*
										 * Under clientLock, unlike the teardowns in discardClientForReconnect()
										 * and closeDetachedSession(). Not an exception to that rule: Paho
										 * dispatches action listeners on its callback thread, so
										 * CommsCallback.stop() takes its same thread shortcut and waits for
										 * nothing. Moving this off that thread would need the same split.
										 */
										synchronized (clientLock) {
											if (client != null) {
												// Force the disconnect and return
												client.disconnectForcibly(0, 1, false);
											}
										}
										return;
									} catch (Exception e) {
										logger.error(
												"{}: server {} - Failed disconnect on failed subscribe granted QoS",
												getClientId(), getMqttServerName(), e);
									}
								}
							}

							@Override
							public void onFailure(IMqttToken asyncActionToken, Throwable exception) {
								synchronized (clientLock) {
									try {
										if (client != null) {
											logger.error(
													"{}: server {} - Failed to subscribe on {} - forcing disconnect",
													getClientId(), getMqttServerName(), topicStr);
											client.disconnectForcibly(0, 1, false);
										} else {
											logger.error("{}: server {} - Failed to subscribe on {} - client is null",
													getClientId(), getMqttServerName(), topicStr);
										}
									} catch (MqttException e) {
										logger.error("{}: server {} - Failed disconnect on failed subscribe",
												getClientId(), getMqttServerName(), e);
									}
								}
							}

						});
					} catch (MqttException e) {
						/*
						 * The remaining batches are never sent, so their SUBACKs never arrive and the BIRTH would be
						 * withheld for the life of the connection. Cycle it instead, as a denied subscription does.
						 */
						logger.error("{}: server {} - Failed to subscribe on {} with QoS={} - forcing disconnect",
								getClientId(), getMqttServerName(), topicStr, qosStr, e);
						try {
							client.disconnectForcibly(0, 1, false);
						} catch (MqttException de) {
							logger.error("{}: server {} - Failed disconnect on failed subscribe", getClientId(),
									getMqttServerName(), de);
						}
						break;
					}

					subscribedCount += size;

				}
			} else {
				if (trackFirstConnection && !firstConnection) {
					logger.warn("{}: No subscriptions for {}", getClientId(), getClientId());
				}

				// Nothing to wait for
				subscriptionsConfirmedGeneration = generation;
				confirmedOnConnect = true;
			}

			if (subscriptionsConfirmedGeneration != generation && connectGeneration.get() == generation && client != null
					&& client.isConnected()) {
				startSubAckWatchdog(generation, client);
			}

			// Mark that the client has finished re-subscribing
			resubscribed = true;

			/*
			 * Publish a standard Birth/Death Certificate if a baseTopic has been defined. With subscriptions still
			 * awaiting their SUBACKs the BIRTH is withheld here and published by onSubscriptionsConfirmed() instead.
			 */
			if (onlineState) {
				publishBirthMessage();
			} else {
				try {
					/*
					 * Published without waiting for the acknowledgement, unlike every other caller that asks for a
					 * confirmed death certificate. This runs on Paho's callback thread, and deliveryComplete() -
					 * the callback that would clear the token and end the wait - is dispatched by that same thread.
					 * So the wait cannot be satisfied from here: it runs its full keepAlive * 4 quarter seconds -
					 * keepAlive seconds, 30 by default - and returns having confirmed nothing, with clientLock held
					 * throughout.
					 *
					 * The rule is the one already recorded on birthRecoveryThread, for the same reason and the same
					 * thread - it was written for publishBirthMessage() and applies just as much to this arm of the
					 * same if. Moving the wait off clientLock would not help: the confirmation is unobtainable on
					 * this thread whatever the lock is doing.
					 *
					 * setOnlineState() makes the same call and keeps its wait. Reached from an application thread,
					 * the confirmation can arrive there, so that site costs lock hold time rather than confirming
					 * nothing - a different fix, and left alone here. See the note on it.
					 */
					this.publishLwt(false);
				} catch (Exception e) {
					logger.error("Failed to publish the LWT", e);
				}
			}

			firstConnection = false;
		}

		if (confirmedOnConnect) {
			notifySubscriptionsConfirmed();
		}
	}

	/**
	 * Marks the given connection's subscriptions as confirmed and publishes the BIRTH that connectComplete() withheld.
	 *
	 * Runs on Paho's callback thread, from the action listener of the last SUBACK to arrive.
	 *
	 * @param generation the connection the SUBACKs were for
	 */
	private void onSubscriptionsConfirmed(long generation) {
		// Same reasoning as publishBirthMessage(): do not park the callback thread behind a teardown
		if (isDisconnectInProgress()) {
			logger.debug("{}: Not confirming the subscriptions - a disconnect is in progress", getClientId());
			return;
		}

		synchronized (clientLock) {
			if (generation != connectGeneration.get()) {
				logger.debug("{}: Ignoring SUBACKs for an earlier connection", getClientId());
				return;
			}

			logger.debug("{}: server {} - All subscriptions confirmed", getClientId(), getMqttServerName());
			subscriptionsConfirmedGeneration = generation;
			cancelSubAckWatchdog();

			if (onlineState) {
				publishBirthMessage();
			}
		}

		notifySubscriptionsConfirmed();
	}

	/*
	 * Outside clientLock, like the other application callbacks: what the application does on hearing it is its own
	 * business, and must not be able to stall this client's lock.
	 */
	private void notifySubscriptionsConfirmed() {
		try {
			getCallback().subscriptionsConfirmed(getMqttServerName(), getMqttServerUrl(), getClientId());
		} catch (Exception e) {
			logger.error("{}: The subscriptionsConfirmed callback failed", getClientId(), e);
		}
	}

	/**
	 * Sets the 'track first connection' flag
	 * 
	 * @param trackFirstConnection - the 'track first connection' flag as {@link boolean}
	 */
	public void setTrackFirstConnection(boolean trackFirstConnection) {
		synchronized (clientLock) {
			this.trackFirstConnection = trackFirstConnection;
		}
	}

	public void setOnlineState(boolean newOnlineState) {
		synchronized (clientLock) {
			if (this.onlineState == newOnlineState) {
				return;
			} else {
				this.onlineState = newOnlineState;

				if (onlineState) {
					publishBirthMessage();
				} else {
					try {
						/*
						 * Left waiting under clientLock, deliberately, unlike the same call in connectComplete().
						 *
						 * The difference is who can end the wait. This runs on an application thread, so Paho's
						 * callback thread stays free to dispatch the deliveryComplete() that clears the token - the
						 * wait is satisfiable here, where on the callback thread it never was. What it costs is lock
						 * hold time, up to keepAlive seconds and only when nothing acknowledges, rather than the
						 * guaranteed full-budget stall that made the other site worth changing.
						 *
						 * A confirmed death certificate is worth that, so the fix here is not to drop the wait but to
						 * take it outside the lock the way disconnectSession() does: publish under clientLock,
						 * record the token, wait on that token once the lock is released. Pre-existing, and left for
						 * its own change rather than folded into this one.
						 */
						this.publishLwt(true);
					} catch (Exception e) {
						logger.error("Failed to publish the LWT when setting the online state", e);
					}
				}
			}
		}
	}

	/**
	 * Publishes the BIRTH, or forces a reconnect if the acknowledged path cannot take it right now.
	 *
	 * Deferred, not published, while {@link #isSubscriptionsConfirmed()} is false: the call returns without publishing,
	 * and the BIRTH goes out when the last SUBACK on the connection is granted, if the client is still online then.
	 *
	 * The backpressure check happens BEFORE publishing, for the same reason as
	 * {@link #publishLwtWithFallback(byte[])}: {@link #publishOrBuffer(String, byte[], int, boolean)} appends to the
	 * buffer and then returns null, so reacting to the null afterwards would leave a queued copy behind and could
	 * deliver the BIRTH twice.
	 *
	 * Where the LWT falls back to QoS 0, this falls back to a reconnect. The death certificate has no second chance -
	 * the buffer is torn down moments later and a clean DISCONNECT suppresses the Will - but a BIRTH does: the
	 * session it announces is the thing being restarted, so dropping the connection and letting connect() publish it
	 * again on a fresh session is both simpler and more correct than announcing a session whose BIRTH never went out.
	 *
	 * A buffered BIRTH is not a published BIRTH. Before the publish buffer existed this could not arise, because
	 * publish() blocked until the message was handed to Paho, so "returned without throwing" meant "on the wire" -
	 * which is the behaviour this method was written against, and why it recovers only from an exception.
	 */
	public void publishBirthMessage() {
		/*
		 * Checked before clientLock, not inside it. A session being torn down has no use for a BIRTH, and the
		 * teardown holds this lock across a bounded buffer drain - so a callback thread arriving here would park on
		 * it for that long, stalling every other callback for this client, only to find a session that is gone.
		 */
		if (isDisconnectInProgress()) {
			logger.debug("{}: Not publishing the BIRTH - a disconnect is in progress", getClientId());
			return;
		}

		synchronized (clientLock) {
			/*
			 * client is null checked as well as birthTopic. The escalation below tears the session down through
			 * disconnect(), which clears the client field, so a second call - setOnlineState() after a teardown, say -
			 * would otherwise dereference null here. publishLwt() guards the same way.
			 */
			if (birthTopic == null || client == null || !client.isConnected()) {
				return;
			}

			/*
			 * Every route into the BIRTH passes here - connectComplete(), setOnlineState() and the STATE correction in
			 * TahuHostCallback - so this is the one place the subscription gate is enforced. Withheld, not dropped:
			 * the SUBACK that completes the confirmation calls back in here.
			 */
			if (!isSubscriptionsConfirmed()) {
				logger.debug("{}: Not publishing the BIRTH yet - the subscriptions have not all been confirmed",
						getClientId());
				return;
			}

			/*
			 * The two conditions publishOrBuffer() buffers on. Reached from setOnlineState() mid-session, where the
			 * window can be exhausted; connect() rebuilds the semaphore before the client exists, so the
			 * connectComplete() route always finds a full window and an empty buffer.
			 *
			 * Both are the ordinary backpressure the buffer exists to absorb and both clear on the next
			 * acknowledgement, so a moment's wait is worth taking rather than letting a message queued for
			 * milliseconds cost the whole session. That wait is taken on a worker: see birthRecoveryThread.
			 */
			if (getAvailablePublishPermits() == 0 || getPublishBufferDepth() > 0) {
				startBirthRecovery(true);
				return;
			}

			try {
				publishBirth();
			} catch (TahuException ce) {
				logger.error("{}: Error in birth topic publish on connect", getClientId(), ce);
				startBirthRecovery(false);
			}
		}
	}

	/**
	 * Publishes the BIRTH inline. Callers must hold {@link #clientLock} and must have established that there is a
	 * client, a birth topic and a publishable window.
	 *
	 * @throws TahuException if the BIRTH could not be handed to the MQTT client
	 */
	private void publishBirth() throws TahuException {
		synchronized (clientLock) {
			if (useSparkplugStatePayload) {
				byte[] payload;
				try {
					ObjectMapper mapper = new ObjectMapper();
					StatePayload statePayload = new StatePayload(true, lastStateDeathPayloadTimestamp);
					logger.debug("{}: Publishing Sparkplug BIRTH on {} with retain={} and payload: {}", getClientId(),
							birthTopic, birthRetain, statePayload);
					payload = mapper.writeValueAsString(statePayload).getBytes();
				} catch (Exception e) {
					// Reconnecting cannot fix a payload that will not encode, so there is nothing to recover
					logger.error("{}: Failed to encode the BIRTH message on {}", getClientId(), birthTopic, e);
					return;
				}

				/*
				 * Deliberately outside the encode handler above - a failed publish must reach the caller's recovery
				 * rather than being logged and swallowed.
				 */
				publish(birthTopic, payload, MqttOperatorDefs.QOS1, birthRetain, false);
			} else {
				logger.debug("{}: Publishing BIRTH on {} with retain={}", getClientId(), birthTopic, birthRetain);
				publish(birthTopic, birthPayload, MqttOperatorDefs.QOS1, birthRetain, false);
			}
		}
	}

	/**
	 * Starts the off-thread BIRTH recovery: optionally waits for a publishable window and retries, and tears the
	 * session down if the BIRTH still cannot go out.
	 *
	 * Always on a worker, never on the calling thread. Two of the three routes into {@link #publishBirthMessage()} -
	 * connectComplete() and the STATE correction in the host callback - arrive on Paho's single callback thread, and
	 * that is the thread deliveryComplete() runs on. Waiting there blocks the only thread that could return the
	 * permit being waited for, and tearing down there re-enters connect() from inside connectComplete().
	 *
	 * @param awaitWindow true to wait for the backpressure to clear and retry, false to escalate immediately
	 */
	private void startBirthRecovery(boolean awaitWindow) {
		synchronized (clientLock) {
			/*
			 * One recovery per session, not one per live thread. A worker started for an earlier session can still
			 * be alive here; suppressing on that would drop a new session's genuine BIRTH failure.
			 */
			if (birthRecoveryThread != null && birthRecoveryThread.isAlive() && birthRecoverySession == client) {
				logger.debug("{}: BIRTH recovery already running for this session", getClientId());
				return;
			}

			birthRecoverySession = client;
			birthRecoveryThread = new Thread(new BirthRecovery(awaitWindow, client),
					"TahuBirthRecovery-" + getClientId().getMqttClientId());
			birthRecoveryThread.setDaemon(true);
			birthRecoveryThread.start();
		}
	}

	/**
	 * Cycles the live connection after the MQTT Server refused a subscription on it, if the application opted in with
	 * {@link #setReconnectOnRefusedSubscription(boolean)}. Called from subscribe(), under {@link #clientLock}.
	 *
	 * The teardown runs on a worker for the same reasons as {@link BirthRecovery}: the Paho close must not run under
	 * clientLock, and subscribe() can be reached from Paho's callback thread. It is scoped to the session the refusal
	 * happened on, so a second refusal racing the first tears nothing else down.
	 *
	 * @param topic the topic whose subscription was refused
	 */
	private void onSubscriptionRefused(String topic) {
		if (!reconnectOnRefusedSubscription) {
			return;
		}

		logger.error("{}: server {} - The subscription on {} was refused - cycling the connection", getClientId(),
				getMqttServerName(), topic);
		// No longer confirmed from this moment, not only once the teardown has run
		invalidateSubscriptions();
		cycleSession(client, "Subscription refused on " + topic, "TahuSubscriptionRefused-");
	}

	/**
	 * Cycles the connection if its SUBACKs have not all arrived within {@link #getSubAckTimeout()}.
	 *
	 * Scheduled on the shared {@link #SUBACK_WATCHDOG} thread, and cancelled when the SUBACKs arrive or the connection
	 * goes. The decision and the write-off are made together under clientLock, so a SUBACK arriving as the timeout
	 * fires either confirms the connection first, or finds it written off and publishes no BIRTH.
	 *
	 * The caller must hold {@link #clientLock}.
	 *
	 * @param generation the connection the SUBACKs were requested on
	 * @param session the session they were requested on
	 */
	private void startSubAckWatchdog(long generation, TahuMqttAsyncClient session) {
		final long timeout = getSubAckTimeout();
		if (timeout <= 0) {
			return;
		}

		cancelSubAckWatchdog();
		subAckWatchdog = SUBACK_WATCHDOG.schedule(() -> {
			synchronized (clientLock) {
				if (connectGeneration.get() != generation || subscriptionsConfirmedGeneration == generation
						|| client != session || !session.isConnected()) {
					return;
				}
				logger.error("{}: server {} - The SUBACKs did not all arrive within {}ms - cycling the connection",
						getClientId(), getMqttServerName(), timeout);
				invalidateSubscriptions();
			}

			cycleSession(session, "SUBACKs not received within " + timeout + "ms", "TahuSubAckTimeout-");
		}, timeout, TimeUnit.MILLISECONDS);
	}

	private void cancelSubAckWatchdog() {
		ScheduledFuture<?> watchdog = subAckWatchdog;
		if (watchdog != null) {
			subAckWatchdog = null;
			watchdog.cancel(false);
		}
	}

	private static ScheduledThreadPoolExecutor createSubAckWatchdogExecutor() {
		ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, runnable -> {
			Thread thread = new Thread(runnable, "TahuSubAckWatchdog");
			thread.setDaemon(true);
			return thread;
		});
		executor.setRemoveOnCancelPolicy(true);
		/*
		 * Let the single core thread exit when nothing is pending. A worker never gives up while it is the last one
		 * and the queue still holds a task (ThreadPoolExecutor.getTask), so a scheduled timeout always has a thread to
		 * run it; the only effect is that the thread is gone a second after the last SUBACK is confirmed or the last
		 * client disconnects, instead of pinning the class loader until the JVM exits.
		 */
		executor.setKeepAliveTime(SUBACK_WATCHDOG_IDLE_MILLIS, TimeUnit.MILLISECONDS);
		executor.allowCoreThreadTimeOut(true);
		return executor;
	}

	/**
	 * Tears the given session down so the MQTT Server publishes its Will, then re-arms the reconnect.
	 *
	 * On a worker for the same reasons as {@link BirthRecovery}: the Paho close must not run under clientLock, and the
	 * callers can be on Paho's callback thread. Scoped to the session, so a second cycle racing the first tears
	 * nothing else down.
	 *
	 * @param session the session to tear down
	 * @param reason why, for the connectionLost cause
	 * @param threadPrefix the worker thread's name prefix
	 */
	private void cycleSession(TahuMqttAsyncClient session, String reason, String threadPrefix) {
		Thread worker = new Thread(() -> {
			/*
			 * sendDisconnect false so the MQTT Server publishes the Will, and publishLwt false because a connection
			 * whose subscriptions are not all in place should not be confirming anything on its way out - the Will is
			 * the better carrier, as it is for a failed BIRTH.
			 */
			boolean tornDown;
			try {
				tornDown = disconnectSession(session, 0, 1, false, false, false);
			} catch (Exception e) {
				// As in BirthRecovery: the session was detached before anything that can throw ran
				logger.error("{}: Failed to close the session - {}", getClientId(), reason, e);
				tornDown = true;
			}

			// Re-arm the reconnect - a locally requested disconnect produces no connectionLost from Paho
			if (tornDown) {
				getCallback().connectionLost(getMqttServerName(), getMqttServerUrl(), getClientId(),
						new Throwable(reason));
			}
		}, threadPrefix + getClientId().getMqttClientId());
		worker.setDaemon(true);
		worker.start();
	}

	private class BirthRecovery implements Runnable {

		private final boolean awaitWindow;

		/*
		 * The session this worker was started for. Everything below acts on it by identity rather than on whatever
		 * happens to be installed when the worker wakes: the wait is bounded but the lock that follows it is not, and
		 * a session can be lost and replaced in that gap. Acting on the wrong one would publish a second retained
		 * BIRTH onto a session that already announced itself, or tear down a healthy one.
		 */
		private final TahuMqttAsyncClient session;

		BirthRecovery(boolean awaitWindow, TahuMqttAsyncClient session) {
			this.awaitWindow = awaitWindow;
			this.session = session;
		}

		@Override
		public void run() {
			// Outside clientLock: the permit this waits for is returned by deliveryComplete(), which needs it too.
			if (awaitWindow) {
				awaitPublishableWindow(BIRTH_BACKPRESSURE_WAIT);
			}

			synchronized (clientLock) {
				if (client != session) {
					// The failure this worker was started for belongs to a session that is no longer live.
					logger.debug("{}: Abandoning BIRTH recovery - the session it was started for is gone",
							getClientId());
					return;
				}

				if (birthTopic == null || !client.isConnected()) {
					return;
				}

				if (awaitWindow && getAvailablePublishPermits() > 0 && getPublishBufferDepth() == 0) {
					try {
						publishBirth();
						return;
					} catch (TahuException ce) {
						logger.error("{}: BIRTH publish failed after the window opened", getClientId(), ce);
					}
				}

				logger.error("{}: Could not publish the BIRTH on {} - tearing the session down", getClientId(),
						birthTopic);
			}

			/*
			 * Outside clientLock, and scoped to this session. disconnectSession() re-checks the identity under the
			 * lock, so losing the race here costs nothing.
			 *
			 * sendDisconnect false so the MQTT server publishes the Will rather than treating this as a graceful
			 * exit, and publishLwt false because there is no acknowledged death to send from a session that never
			 * announced itself - the Will is the better carrier.
			 */
			boolean tornDown;
			try {
				tornDown = disconnectSession(session, 0, 1, false, false, false);
			} catch (Exception e) {
				/*
				 * The close failed, but detachSession() had already cleared the session before anything that can
				 * throw ran - so the client is gone and recovery still has to be re-armed. Treating a throw as "not
				 * torn down" is what left a host permanently offline whenever close() raced the socket teardown.
				 */
				logger.error("{}: Failed to close the session after a failed BIRTH publish", getClientId(), e);
				tornDown = true;
			}

			/*
			 * Re-arm recovery. disconnect() stops the connection monitor, stops the connect runnable and clears the
			 * client field, and a locally requested disconnect produces no connectionLost from Paho -
			 * ClientComms.shutdownConnection passes a null cause, and CommsCallback only forwards a non-null one. A
			 * host application whose only reconnect is the connectionLost callback would otherwise stay offline for
			 * good, with a retained offline STATE on its topic. Clients that poll isConnected() in their own run
			 * loop are unaffected either way.
			 */
			if (tornDown) {
				getCallback().connectionLost(getMqttServerName(), getMqttServerUrl(), getClientId(),
						new Throwable("BIRTH publish failed"));
			}
		}
	}

	/**
	 * Publishes the LWT at its configured QoS, falling back to QoS 0 if the acknowledged path cannot take it.
	 *
	 * The LWT is the last thing this client sends, the publish buffer is torn down moments later, and on a clean
	 * DISCONNECT the MQTT server suppresses the Will - so the explicit publish is the only death certificate there
	 * will be. A buffered or rejected LWT is therefore as good as lost, where for ordinary data either outcome is
	 * recoverable.
	 *
	 * The backpressure check happens BEFORE publishing, not after. {@link #publishOrBuffer(String, byte[], int,
	 * boolean)} appends to the buffer and then returns null, so reacting to the null afterwards would leave a queued
	 * copy behind and could deliver the LWT twice - once at QoS 0 here and once from the drain thread. Testing the
	 * two conditions that cause buffering up front avoids that.
	 *
	 * A genuine failure - not connected, no client - is still rethrown so it reaches disconnect(), which is what 3.x
	 * intended by moving the publish outside the encode handler.
	 */
	private IMqttDeliveryToken publishLwtWithFallback(byte[] payload) throws TahuException {
		// The two conditions publishOrBuffer() buffers on: an exhausted in-flight window, or a non-empty buffer
		// that this message would have to queue behind to keep ordering.
		if (lwtQoS > MqttOperatorDefs.QOS0 && (getAvailablePublishPermits() == 0 || getPublishBufferDepth() > 0)) {
			return publishLwtAtQos0(payload);
		}

		IMqttDeliveryToken token;
		try {
			token = publish(lwtTopic, payload, lwtQoS, lwtRetain, false);
		} catch (TahuException e) {
			token = publishLwtAtQos0(payload);
			if (token == null) {
				throw e;
			}
			return token;
		}

		// Belt and braces for the race the check above cannot close: a permit can be taken, or the buffer filled,
		// between the check and the publish. Rare, and a duplicate retained death certificate is harmless.
		return token != null ? token : publishLwtAtQos0(payload);
	}

	/*
	 * Republishes the LWT at QoS 0. QoS 0 needs no in-flight permit and is never buffered, so it can still leave the
	 * process when the acknowledged path cannot. The acknowledgement is given up in exchange, which is the right
	 * trade for a retained message - a subscriber that connects later still reads it from the MQTT server.
	 */
	private IMqttDeliveryToken publishLwtAtQos0(byte[] payload) {
		lwtDowngradedToQos0 = true;
		logger.warn("{}: LWT on {} cannot be published at QoS {} - the in-flight window is exhausted or the publish "
				+ "buffer is in use. Retrying at QoS 0 so the death certificate is not lost.", getClientId(), lwtTopic,
				lwtQoS);
		try {
			return publish(lwtTopic, payload, MqttOperatorDefs.QOS0, lwtRetain);
		} catch (Exception e) {
			logger.error("{}: Failed to publish the LWT on {} at QoS 0", getClientId(), lwtTopic, e);
			return null;
		}
	}

	public void publishLwt(boolean waitForLwt) throws MqttException, TahuException {
		/*
		 * Same reasoning as publishBirthMessage(), with one difference that matters: the disconnect path publishes
		 * the death certificate through publishLwtNow() rather than through here. Guarding that call too would skip
		 * the LWT on every disconnect, which is the one moment it exists for.
		 */
		if (isDisconnectInProgress()) {
			logger.debug("{}: Not publishing the LWT - a disconnect is in progress and will publish it", getClientId());
			return;
		}

		publishLwtNow(waitForLwt);
	}

	/**
	 * Publishes the LWT unconditionally, for the disconnect path that is itself the reason a disconnect is in
	 * progress. Every other caller goes through {@link #publishLwt(boolean)}.
	 *
	 * @return the death certificate this call published, or null if it published nothing - the topic was unset, the
	 *         client was already down, the payload would not encode, or the publish failed. A caller that means to
	 *         confirm the certificate must wait on this token rather than on {@link #lwtDeliveryToken}: the field is
	 *         the live token and is cleared by every teardown, so a wait keyed off it can be satisfied by a publish
	 *         that is not the one being confirmed - or, as it was, by its own teardown clearing it.
	 */
	private IMqttDeliveryToken publishLwtNow(boolean waitForLwt) throws MqttException, TahuException {
		IMqttDeliveryToken published = null;
		synchronized (clientLock) {
			boolean clientConnected = client != null && client.isConnected();
			boolean lwtDeliveryComplete = false;
			lwtDowngradedToQos0 = false;
			// Nothing attempted yet means nothing for disconnect() to escalate over
			lwtPublishSucceeded = true;
			if (lwtTopic != null && clientConnected) {
				boolean lwtPublished = false;
				// Flipped back to true below only if the message actually reaches the MQTT client
				lwtPublishSucceeded = false;
				synchronized (lwtDeliveryLock) {
					/*
					 * Synchronization with the deliveryComplete() callback is needed to ensure that
					 * the publish() call is fully completed and the lwtDeliveryToken is set before
					 * it is being nullified in the Paho callback.
					*/
					if (useSparkplugStatePayload) {
						byte[] payload;
						try {
							ObjectMapper mapper = new ObjectMapper();
							StatePayload statePayload = new StatePayload(false, lastStateDeathPayloadTimestamp);
							logger.debug("{}: Publishing Sparkplug LWT on {} with qos={} and retain={} and payload: {}",
									getClientId(), lwtTopic, lwtQoS, lwtRetain, statePayload);
							payload = mapper.writeValueAsString(statePayload).getBytes();
						} catch (Exception e) {
							// Reconnecting cannot fix a payload that will not encode, so there is nothing to recover
							logger.error("{}: Failed to encode the LWT message on {}", getClientId(), lwtTopic, e);
							return null;
						}

						/*
						 * Deliberately outside the encode handler above so a failed publish reaches the caller rather
						 * than being logged and swallowed.
						 */
						published = lwtDeliveryToken = publishLwtWithFallback(payload);
					} else {
						logger.debug("{}: Publishing LWT on {} with qos={} and retain={}", getClientId(), lwtTopic,
								lwtQoS, lwtRetain);
						published = lwtDeliveryToken = publishLwtWithFallback(lwtPayload);
					}
					if (lwtDeliveryToken != null) {
						logger.debug("{}: published on LWT Topic={}, messageId={}", getClientId(), lwtTopic,
								lwtDeliveryToken.getMessageId());
						lwtPublished = true;

						/*
						 * A QoS 0 token means Paho accepted the message, not that the MQTT server received it - there
						 * is no PUBACK, and this path is only reached when that server is already not acknowledging.
						 * Treating it as success sent a clean DISCONNECT, which told the server to suppress the Will
						 * it has held since connect() - so the one remaining chance was spent to protect a publish
						 * that carries no guarantee. The Will is registered at QoS 1, retained, from the same
						 * payload and timestamp, so it is the better of the two; and a duplicate retained death
						 * certificate is harmless, so keeping both costs nothing.
						 */
						lwtPublishSucceeded = !lwtDowngradedToQos0;
					} else {
						logger.warn("Failed to publish LWT {}", lwtTopic);
					}
				}

				/*
				 * The same gate as detachSession(): only an acknowledgeable certificate is worth waiting for. A QoS 0
				 * token - downgraded, or configured that way - completes only on Paho's callback thread, and this wait
				 * holds clientLock, so it could run for keepAlive seconds on a token that carries no guarantee anyway.
				 */
				if (lwtPublished && waitForLwt && lwtPublishSucceeded && lwtQoS > MqttOperatorDefs.QOS0) {
					lwtDeliveryComplete = isLwtDeliveryComplete();
					logger.trace("{}: Completed LWT Delivery? {}", getClientId(), lwtDeliveryComplete);
				} else {
					logger.trace("{}: Not waiting for LWT", getClientId());
				}
			} else {
				logger.debug("{}: Not publishing LWT, client connected state: {}", getClientId(), clientConnected);
			}
		}

		return published;
	}

	private Date getConnectTime() {
		return this.connectTime;
	}

	private Date getDisconnectTime() {
		return this.disconnectTime;
	}

	private void clearConnectTime() {
		this.connectTime = null;
	}

	private void clearDisconnectTime() {
		this.disconnectTime = null;
	}

	private void renewConnectTime() {
		this.connectTime = new Date();
	}

	private void renewDisconnectTime() {
		this.disconnectTime = new Date();
	}

	private long getConnectRetryInterval() {
		return connectRetryInterval;
	}

	public void setConnectRetryInterval(long connectRetryInterval) {
		this.connectRetryInterval = connectRetryInterval;
	}

	private long getConnectAttemptTimeout() {
		return connectAttemptTimeout;
	}

	public void setConnectAttemptTimeout(long connectAttemptTimeout) {
		this.connectAttemptTimeout = connectAttemptTimeout;
	}

	public boolean isAttemptingConnect() {
		return state.inProgress();
	}

	private String getErrorMessage(String prefix, Throwable throwable) {
		return new StringBuilder(prefix).append(": ").append(getErrorMessage(throwable)).toString();
	}

	private String getErrorMessage(Throwable throwable) {
		StringBuilder sb = new StringBuilder(throwable.getMessage());
		Throwable cause = throwable.getCause();
		if (cause != null) {
			sb.append(": ").append(getErrorMessage(cause));
		}
		return sb.toString();
	}

	private void logException(String message, Throwable throwable) {
		String errorMessage = getErrorMessage(message, throwable);
		if (logger.isTraceEnabled()) {
			// Only log the stack trace if trace is enabled
			logger.error("{}: {}", getClientId(), errorMessage, throwable);
		} else {
			logger.error("{}: {}", getClientId(), errorMessage);
		}
	}

	/**
	 * Waits for one specific death certificate to be acknowledged, with no lock held.
	 *
	 * Bound to the token it was given, and asks that token whether it is complete rather than watching
	 * {@link #lwtDeliveryToken}. The field cannot answer this question: it is the live LWT token, every teardown
	 * clears it on its way out, and another teardown can replace it - two can hold claims at once. Keyed off the
	 * field this wait returned immediately, because the teardown that published the certificate cleared the field
	 * before releasing the lock this wait was waiting to be free of.
	 *
	 * Paho completes the token when the PUBACK arrives, from its comms thread rather than from the callback thread
	 * that dispatches {@link #deliveryComplete(IMqttDeliveryToken)}, so the confirmation no longer depends on a
	 * thread this class has just been restructured to stop blocking.
	 *
	 * That holds only for QoS > 0. A QoS 0 token is marked pendingComplete on write, but the completed flag
	 * isComplete() returns is assigned only in Token.notifyComplete(), which a QoS 0 publish reaches solely through
	 * CommsCallback's completion queue - on the callback thread. Such a token therefore confirms nothing and cannot
	 * be relied on to end the wait either, so a certificate that is at QoS 0 by downgrade or by configuration is
	 * never waited on at all: detachSession() gates the capture, and lwtPublishSucceeded - not anything measured
	 * here - is what refuses it a clean DISCONNECT.
	 *
	 * Same budget as {@link #isLwtDeliveryComplete()}: keepAlive * 4 quarter seconds. The difference is that
	 * nothing is blocked while it runs.
	 */
	private void awaitLwtDelivery(IMqttDeliveryToken expected) {
		int counter = keepAlive * 4;
		for (int i = 0; i < counter; i++) {
			if (expected.isComplete()) {
				logger.info("{}: LWT delivery confirmation - done waiting", getClientId());
				return;
			}
			try {
				Thread.sleep(250);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				logger.warn("{}: Interrupted while waiting for LWT", getClientId());
				return;
			}
		}

		logger.warn("{}: LWT delivery confirmation - timeout", getClientId());
	}

	private boolean isLwtDeliveryComplete() {
		int counter = keepAlive * 4;
		for (int i = 0; i < counter; i++) {
			try {
				if (lwtDeliveryToken == null) {
					logger.info("{}: LWT delivery confirmation - done waiting", getClientId());
					return true;
				} else {
					Thread.sleep(250);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				logger.warn("{}: Interrupted while waiting for LWT", getClientId());
			}
		}
		lwtDeliveryToken = null;
		logger.warn("{}: LWT delivery confirmation - timeout", getClientId());
		return false;
	}
}
