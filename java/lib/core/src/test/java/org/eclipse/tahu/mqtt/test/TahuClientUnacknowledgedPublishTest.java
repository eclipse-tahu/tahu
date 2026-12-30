/********************************************************************************
 * Copyright (c) 2026 Cirrus Link Solutions and others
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

package org.eclipse.tahu.mqtt.test;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.tahu.mqtt.ClientCallback;
import org.eclipse.tahu.mqtt.MqttClientId;
import org.eclipse.tahu.mqtt.MqttServerName;
import org.eclipse.tahu.mqtt.MqttServerUrl;
import org.eclipse.tahu.mqtt.TahuClient;
import org.eclipse.tahu.mqtt.UnacknowledgedPublish;
import org.eclipse.tahu.mqtt.UnacknowledgedPublishCallback;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The messages a {@link TahuClient} hands to its {@link UnacknowledgedPublishCallback}, against a stand-in MQTT Server
 * on a local socket that acknowledges only the messages a test tells it to and drops the connection on request. The
 * MQTT client underneath is the real one, because what it does with an unacknowledged message when its connection
 * ends is the behaviour under test.
 */
public class TahuClientUnacknowledgedPublishTest {

	private static final long TIMEOUT_MS = 30000;
	private static final long WAIT_MS = 10000;

	/** How long the connect loop sleeps after an attempt. Long, so a loss falls inside it; under WAIT_MS. */
	private static final int RETRY_INTERVAL_MS = 5000;

	private static final String TOPIC = "unacked/data";

	private StandInServer server;
	private TahuClient tahuClient;
	private final List<String> events = Collections.synchronizedList(new ArrayList<>());
	private final List<UnacknowledgedPublish> handedBack = Collections.synchronizedList(new ArrayList<>());

	@BeforeMethod
	public void setUp() throws Exception {
		events.clear();
		handedBack.clear();
		server = new StandInServer();
	}

	@AfterMethod
	public void tearDown() throws Exception {
		if (tahuClient != null) {
			tahuClient.setAutoReconnect(false);
			try {
				tahuClient.disconnect(0, 1, false, false, false);
			} catch (Exception e) {
				// Already disconnected
			}
			tahuClient = null;
		}
		server.close();
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void aLostConnectionHandsBackWhatWasNotAcknowledgedOldestFirst() throws Exception {
		server.acknowledgeFirst = 2;
		connect(true, true);

		for (int i = 1; i <= 5; i++) {
			tahuClient.publish(TOPIC, payload(i), 1, false);
		}
		server.awaitPublishes(5);
		awaitAcknowledged(2);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(payloads(handedBack), Arrays.asList("m3", "m4", "m5"));
		UnacknowledgedPublish first = handedBack.get(0);
		Assert.assertEquals(first.getTopic(), TOPIC);
		Assert.assertEquals(first.getQos(), 1);
		Assert.assertFalse(first.isRetained());
		Assert.assertEquals(events, Arrays.asList("handedBack 3", "connectionLost"),
				"the application must have the messages before it hears of the loss");
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void theSameIsHandedBackWithCleanSessionOff() throws Exception {
		connect(false, true);

		tahuClient.publish(TOPIC, payload(1), 1, true);
		tahuClient.publish(TOPIC, payload(2), 2, false);
		server.awaitPublishes(2);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(payloads(handedBack), Arrays.asList("m1", "m2"));
		Assert.assertEquals(handedBack.get(1).getQos(), 2);
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void aMessageIsHandedBackOnce() throws Exception {
		connect(true, true);

		tahuClient.publish(TOPIC, payload(1), 1, false);
		server.awaitPublishes(1);
		server.dropConnection();
		awaitEvent("connectionLost");
		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m1"));

		// The next connect closes the MQTT client the lost connection used, which is the other place that hands back
		server.acknowledgeFirst = Integer.MAX_VALUE;
		tahuClient.connect();
		server.awaitConnections(2);
		awaitConnected();
		tahuClient.publish(TOPIC, payload(2), 1, false);
		server.awaitPublishes(2);
		awaitAcknowledged(1);
		tahuClient.disconnect(0, 1, false, false, false);

		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m1"));
		Assert.assertEquals(server.publishes(), Arrays.asList("m1", "m2"), "nothing may be sent again by the client");
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void aDisconnectHandsBackWhatWasNotAcknowledged() throws Exception {
		server.acknowledgeFirst = 1;
		connect(true, true);

		tahuClient.publish(TOPIC, payload(1), 1, false);
		tahuClient.publish(TOPIC, payload(2), 1, false);
		server.awaitPublishes(2);
		awaitAcknowledged(1);
		tahuClient.disconnect(0, 1, false, false, false);

		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m2"));
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void qos0IsNeverHandedBack() throws Exception {
		connect(true, true);

		tahuClient.publish(TOPIC, payload(1), 0, false);
		tahuClient.publish(TOPIC, payload(2), 1, false);
		server.awaitPublishes(2);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m2"));
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void nothingIsHandedBackWithoutACallback() throws Exception {
		connect(true, false);

		tahuClient.publish(TOPIC, payload(1), 1, false);
		server.awaitPublishes(1);
		server.dropConnection();
		awaitEvent("connectionLost");

		// Set too late for the message above: it was published while there was none
		tahuClient.setUnacknowledgedPublishCallback(new Recorder());
		tahuClient.connect();
		server.awaitConnections(2);
		awaitConnected();

		Assert.assertTrue(handedBack.isEmpty(), "handed back: " + payloads(handedBack));
	}

	/** The BIRTH this client publishes for itself speaks for the connection it was sent on. */
	@Test(
			timeOut = TIMEOUT_MS)
	public void theClientsOwnBirthIsNotHandedBack() throws Exception {
		tahuClient = new TahuClient(new MqttClientId("unacked-test", false), new MqttServerName("stand-in"),
				new MqttServerUrl("tcp://localhost:" + server.port()), null, null, true, 30, new Callback(), null,
				false, "unacked/state", "ONLINE".getBytes(StandardCharsets.UTF_8), "unacked/state",
				"OFFLINE".getBytes(StandardCharsets.UTF_8), 1, true);
		tahuClient.setUnacknowledgedPublishCallback(new Recorder());
		tahuClient.setAutoReconnect(false);
		tahuClient.connect();
		awaitConnected();
		server.awaitPublishes(1);
		Assert.assertEquals(server.publishes(), Collections.singletonList("ONLINE"));

		tahuClient.publish(TOPIC, payload(1), 1, false);
		server.awaitPublishes(2);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m1"));
	}

	/**
	 * An application says per message whether it wants it back: a message it builds again on its next connection
	 * anyway is not handed back, whether it was sent or was still in the publish buffer.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aMessageTheApplicationDoesNotWantBackIsNotHandedBack() throws Exception {
		connect(true, true, 2);

		tahuClient.publish(TOPIC, payload(1), 1, false, false);
		tahuClient.publish(TOPIC, payload(2), 1, false, true);
		Assert.assertNull(tahuClient.publish(TOPIC, payload(3), 1, false, false), "the window is full");
		Assert.assertNull(tahuClient.publish(TOPIC, payload(4), 1, false, true));
		server.awaitPublishes(2);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(payloads(handedBack), Arrays.asList("m2", "m4"));
	}

	/**
	 * A message waiting in the publish buffer is discarded when its connection ends. It is handed back after the
	 * ones that were sent, which are older, and says that it was not sent.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aLostConnectionAlsoHandsBackWhatWasStillBuffered() throws Exception {
		server.acknowledgeFirst = 1;
		connect(true, true, 1);

		Assert.assertNotNull(tahuClient.publish(TOPIC, payload(1), 1, false));
		Assert.assertNull(tahuClient.publish(TOPIC, payload(2), 1, false), "the window is full, so this is buffered");
		Assert.assertNull(tahuClient.publish(TOPIC, payload(3), 1, false));
		// The one acknowledgement lets the second message out of the buffer; the third stays in it
		server.awaitPublishes(2);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(payloads(handedBack), Arrays.asList("m2", "m3"));
		Assert.assertTrue(handedBack.get(0).isSent(), "sent from the buffer, and then not acknowledged");
		Assert.assertFalse(handedBack.get(1).isSent());
		Assert.assertEquals(events, Arrays.asList("handedBack 2", "connectionLost"));
		Assert.assertEquals(tahuClient.getPublishBufferDiscardedMessageCount(), 0,
				"a message handed back is not a discarded one");
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void aDisconnectAlsoHandsBackWhatWasStillBuffered() throws Exception {
		connect(true, true, 1);

		tahuClient.publish(TOPIC, payload(1), 1, false);
		tahuClient.publish(TOPIC, payload(2), 1, false);
		server.awaitPublishes(1);
		tahuClient.disconnect(0, 1, false, false, false);

		Assert.assertEquals(payloads(handedBack), Arrays.asList("m1", "m2"));
		Assert.assertEquals(server.publishes(), Collections.singletonList("m1"));
		Assert.assertEquals(tahuClient.getPublishBufferDiscardedMessageCount(), 0);
	}

	/**
	 * A message this client publishes for itself, as it does its BIRTH and LWT, is not handed back from the buffer
	 * either, and is still counted as discarded.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void theClientsOwnMessageIsNotHandedBackFromTheBuffer() throws Exception {
		connect(true, true, 1);

		tahuClient.publish(TOPIC, payload(1), 1, false);
		Method ownPublish = TahuClient.class.getDeclaredMethod("publish", String.class, byte[].class, int.class,
				boolean.class, boolean.class);
		ownPublish.setAccessible(true);
		Assert.assertNull(ownPublish.invoke(tahuClient, "unacked/state", "OWN".getBytes(StandardCharsets.UTF_8), 1,
				true, false), "the window is full, so this is buffered");
		tahuClient.publish(TOPIC, payload(2), 1, false);
		server.awaitPublishes(1);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(payloads(handedBack), Arrays.asList("m1", "m2"));
		Assert.assertEquals(tahuClient.getPublishBufferDiscardedMessageCount(), 1);
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void withoutACallbackBufferedMessagesAreCountedAsDiscarded() throws Exception {
		connect(true, false, 1);

		tahuClient.publish(TOPIC, payload(1), 1, false);
		tahuClient.publish(TOPIC, payload(2), 1, false);
		tahuClient.publish(TOPIC, payload(3), 1, false);
		server.awaitPublishes(1);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(tahuClient.getPublishBufferDiscardedMessageCount(), 2);
		Assert.assertTrue(handedBack.isEmpty());
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void anAsyncPublishIsHandedBack() throws Exception {
		connect(true, true);

		tahuClient.asyncPublish(TOPIC, payload(1), 1, false);
		server.awaitPublishes(1);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m1"));
	}

	/** Losing its messages again is better than failing the reconnect for the application's sake. */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aCallbackThatThrowsDoesNotStopTheLossBeingReportedOrTheNextConnect() throws Exception {
		connect(true, false);
		tahuClient.setUnacknowledgedPublishCallback((mqttServerName, mqttServerUrl, clientId, messages) -> {
			events.add("threw");
			throw new IllegalStateException("from the application");
		});

		tahuClient.publish(TOPIC, payload(1), 1, false);
		server.awaitPublishes(1);
		server.dropConnection();
		awaitEvent("connectionLost");
		Assert.assertEquals(events, Arrays.asList("threw", "connectionLost"));

		tahuClient.connect();
		server.awaitConnections(2);
		awaitConnected();
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void nothingIsHandedBackOnceTheCallbackIsRemoved() throws Exception {
		connect(true, true);

		tahuClient.publish(TOPIC, payload(1), 1, false);
		server.awaitPublishes(1);
		tahuClient.setUnacknowledgedPublishCallback(null);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertTrue(handedBack.isEmpty());
	}

	/**
	 * A message kept from the publish buffer is not counted as discarded, because it is going to be handed back. If the
	 * callback is removed before it is, the message is lost after all, and is counted then.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aBufferedMessageKeptForACallbackThatIsThenRemovedIsCountedAsDiscarded() throws Exception {
		connect(true, true, 1);

		Assert.assertNotNull(tahuClient.publish(TOPIC, payload(1), 1, false));
		Assert.assertNull(tahuClient.publish(TOPIC, payload(2), 1, false), "the window is full, so this is buffered");
		server.awaitPublishes(1);

		// The teardown that discards the buffer, then the application removing its callback before the hand-back
		invokePrivate("shutdownPublishBufferDrainThread");
		Assert.assertEquals(tahuClient.getPublishBufferDiscardedMessageCount(), 0, "kept to hand back, so not yet");
		tahuClient.setUnacknowledgedPublishCallback(null);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertTrue(handedBack.isEmpty());
		Assert.assertEquals(tahuClient.getPublishBufferDiscardedMessageCount(), 1,
				"the buffered message is lost and must be counted; the sent one was never in the buffer");
	}

	/**
	 * The drain thread can be holding the head of the publish buffer, its send having just failed, when a teardown
	 * discards the rest of the buffer and retires the drain. That message is older than the rest, so it is kept ahead
	 * of them, and it waits for the teardown's hand-back so that the messages the session had sent still come first.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aMessageARetiredDrainWasSendingIsHandedBackAheadOfTheRestOfTheBuffer() throws Exception {
		connect(true, true, 1);

		Assert.assertNotNull(tahuClient.publish(TOPIC, payload(1), 1, false));
		Assert.assertNull(tahuClient.publish(TOPIC, payload(3), 1, false), "the window is full, so this is buffered");
		Assert.assertNull(tahuClient.publish(TOPIC, payload(4), 1, false));
		server.awaitPublishes(1);

		// What the drain still holds on its stack when its send throws: the message that was ahead of m3 and m4
		Class<?> bufferedPublishClass = Class.forName("org.eclipse.tahu.mqtt.TahuClient$BufferedPublish");
		Constructor<?> ctor = bufferedPublishClass.getDeclaredConstructor(String.class, byte[].class, int.class,
				boolean.class, boolean.class);
		ctor.setAccessible(true);
		Object attempted = ctor.newInstance(TOPIC, payload(2), 1, false, true);
		Field drainField = TahuClient.class.getDeclaredField("publishBufferDrain");
		drainField.setAccessible(true);
		Object retiredDrain = drainField.get(tahuClient);

		// The teardown that wins the monitor in the gap, then the drain giving its message up
		invokePrivate("shutdownPublishBufferDrainThread");
		Method requeueOrDrop = TahuClient.class.getDeclaredMethod("requeueOrDrop", bufferedPublishClass,
				Throwable.class, Class.forName("org.eclipse.tahu.mqtt.TahuClient$PublishBufferDrain"));
		requeueOrDrop.setAccessible(true);
		Assert.assertEquals(requeueOrDrop.invoke(tahuClient, attempted, new RuntimeException("send failed"),
				retiredDrain), 0L);
		Assert.assertTrue(handedBack.isEmpty(), "handed back ahead of the sent message: " + payloads(handedBack));
		Field handBackAfterTeardown = retiredDrain.getClass().getDeclaredField("handBackAfterTeardown");
		handBackAfterTeardown.setAccessible(true);
		Assert.assertFalse((Boolean) handBackAfterTeardown.get(retiredDrain), "the teardown has yet to hand back");

		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(payloads(handedBack), Arrays.asList("m1", "m2", "m3", "m4"));
		Assert.assertEquals(events, Arrays.asList("handedBack 4", "connectionLost"));
		Assert.assertEquals(tahuClient.getPublishBufferDiscardedMessageCount(), 0);
	}

	/**
	 * A buffered message the MQTT client refuses is given up once its retries are spent, on a connection that is
	 * still up. Nothing ends that connection, so the drain hands the message back itself. Through the real drain:
	 * the MQTT client refuses a topic with a wildcard in it, which the publish buffer took without looking.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aBufferedMessageThatCannotBeSentIsHandedBackWhileTheConnectionIsUp() throws Exception {
		server.holdAcknowledgements = true;
		server.acknowledgeFirst = 1;
		connect(true, true, 1);

		Assert.assertNotNull(tahuClient.publish(TOPIC, payload(1), 1, false));
		Assert.assertNull(tahuClient.publish("unacked/#", payload(2), 1, false),
				"the window is full, so this is buffered");
		Assert.assertNull(tahuClient.publish(TOPIC, payload(3), 1, false));
		server.awaitPublishes(1);
		// The acknowledgement gives the drain its permit: it tries the second message until it gives it up
		server.releaseAcknowledgements();

		awaitEvent("handedBack 1");
		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m2"));
		Assert.assertEquals(handedBack.get(0).getTopic(), "unacked/#");
		Assert.assertFalse(handedBack.get(0).isSent());
		server.awaitPublishes(2);
		Assert.assertEquals(server.publishes(), Arrays.asList("m1", "m3"), "the message behind it is still sent");
		Assert.assertTrue(tahuClient.isConnected());
		Assert.assertEquals(events, Collections.singletonList("handedBack 1"), "the connection must not have ended");
		Assert.assertEquals(tahuClient.getPublishBufferDiscardedMessageCount(), 0,
				"a message handed back is not a discarded one");
	}

	/**
	 * As above, but the teardown that retired the drain had handed back before the drain gave its message up. No
	 * other hand-back would come before the next connect, so the drain is told to hand it back itself.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aRetiredDrainHandsItsMessageBackItselfOnceTheTeardownHasHandedBack() throws Exception {
		connect(true, true, 1);

		Class<?> bufferedPublishClass = Class.forName("org.eclipse.tahu.mqtt.TahuClient$BufferedPublish");
		Constructor<?> ctor = bufferedPublishClass.getDeclaredConstructor(String.class, byte[].class, int.class,
				boolean.class, boolean.class);
		ctor.setAccessible(true);
		Object attempted = ctor.newInstance(TOPIC, payload(1), 1, false, true);
		Field drainField = TahuClient.class.getDeclaredField("publishBufferDrain");
		drainField.setAccessible(true);
		Object retiredDrain = drainField.get(tahuClient);
		Field handBackAfterTeardown = retiredDrain.getClass().getDeclaredField("handBackAfterTeardown");
		handBackAfterTeardown.setAccessible(true);

		// The teardown retires the drain and hands back, and only then does the drain give its message up
		invokePrivate("shutdownPublishBufferDrainThread");
		Method handBack = TahuClient.class.getDeclaredMethod("handBackUnacknowledged",
				Class.forName("org.eclipse.tahu.mqtt.TahuMqttAsyncClient"), String.class);
		handBack.setAccessible(true);
		handBack.invoke(tahuClient, null, "the teardown");
		Assert.assertFalse((Boolean) handBackAfterTeardown.get(retiredDrain));
		Method requeueOrDrop = TahuClient.class.getDeclaredMethod("requeueOrDrop", bufferedPublishClass,
				Throwable.class, Class.forName("org.eclipse.tahu.mqtt.TahuClient$PublishBufferDrain"));
		requeueOrDrop.setAccessible(true);
		Assert.assertEquals(requeueOrDrop.invoke(tahuClient, attempted, new RuntimeException("send failed"),
				retiredDrain), 0L);

		Assert.assertTrue((Boolean) handBackAfterTeardown.get(retiredDrain),
				"nothing would hand the message back before the next connect");
		// What the drain's thread then does
		handBack.invoke(tahuClient, null, "a buffered publish could not be sent");
		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m1"));
	}

	private void invokePrivate(String method) throws Exception {
		Method declared = TahuClient.class.getDeclaredMethod(method);
		declared.setAccessible(true);
		declared.invoke(tahuClient);
	}

	/** An acknowledged message must not stay noted: a connection can last for months. */
	@Test(
			timeOut = TIMEOUT_MS)
	public void anAcknowledgedMessageIsForgotten() throws Exception {
		server.acknowledgeFirst = 3;
		connect(true, true);

		for (int i = 1; i <= 4; i++) {
			tahuClient.publish(TOPIC, payload(i), 1, false);
		}
		server.awaitPublishes(4);
		awaitAcknowledged(3);

		Field clientField = TahuClient.class.getDeclaredField("client");
		clientField.setAccessible(true);
		Object session = clientField.get(tahuClient);
		Field notedField = session.getClass().getDeclaredField("unacknowledged");
		notedField.setAccessible(true);
		Map<?, ?> noted = (Map<?, ?>) notedField.get(session);
		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WAIT_MS);
		while (sizeOf(noted) != 1) {
			Assert.assertTrue(System.nanoTime() < deadline, sizeOf(noted) + " messages still noted");
			Thread.sleep(10);
		}
	}

	/**
	 * The MQTT Server has a QoS 2 message once it answers PUBREC, but the exchange is not finished and the client
	 * cannot be told apart from one whose message never arrived. It is handed back, so publishing it again delivers
	 * it twice: the callback's documentation says so.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aQos2MessageTheServerHasConfirmedReceivingIsStillHandedBack() throws Exception {
		server.acknowledgeFirst = 1;
		connect(true, true);

		tahuClient.publish(TOPIC, payload(1), 2, false);
		server.awaitPublishes(1);
		server.awaitPubrels(1);
		server.dropConnection();
		awaitEvent("connectionLost");

		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m1"));
		Assert.assertEquals(handedBack.get(0).getQos(), 2);
	}

	/**
	 * With Clean Session off, a connection lost while the connect loop is still running is reconnected on the same
	 * MQTT client, which sends its unacknowledged messages again itself. Handing them back as well would publish
	 * each twice. They are handed back when that client is closed with them still unacknowledged.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aMessageTheMqttClientSendsAgainItselfIsNotHandedBackUntilThatClientIsClosed() throws Exception {
		tahuClient = new TahuClient(new MqttClientId("unacked-test", false), new MqttServerName("stand-in"),
				new MqttServerUrl("tcp://localhost:" + server.port()), null, null, false, 30, new Callback(), null,
				false);
		tahuClient.setUnacknowledgedPublishCallback(new Recorder());
		tahuClient.setAutoReconnect(true);
		// The connect loop sleeps this long after each attempt before it looks again: the loss falls inside it
		tahuClient.setConnectRetryInterval(RETRY_INTERVAL_MS);
		tahuClient.connect();
		awaitConnected();

		tahuClient.publish(TOPIC, payload(1), 1, false);
		server.awaitPublishes(1);
		server.dropConnection();
		awaitEvent("connectionLost");
		assertLostInsideTheConnectLoop();

		server.awaitConnections(2);
		server.awaitPublishes(2);
		Assert.assertEquals(server.publishes(), Arrays.asList("m1", "m1"), "sent again by the MQTT client");
		Assert.assertTrue(handedBack.isEmpty(), "handed back as well: " + payloads(handedBack));

		tahuClient.setAutoReconnect(false);
		tahuClient.disconnect(0, 1, false, false, false);
		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m1"));
	}

	/**
	 * With Clean Session on, the MQTT client reconnected by the connect loop has dropped what it had sent, so those
	 * messages are handed back when the connection is lost and are not sent again by the MQTT client.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void withCleanSessionOnALossInsideTheConnectLoopHandsBackAtOnce() throws Exception {
		tahuClient = new TahuClient(new MqttClientId("unacked-test", false), new MqttServerName("stand-in"),
				new MqttServerUrl("tcp://localhost:" + server.port()), null, null, true, 30, new Callback(), null,
				false);
		tahuClient.setUnacknowledgedPublishCallback(new Recorder());
		tahuClient.setAutoReconnect(true);
		tahuClient.setConnectRetryInterval(RETRY_INTERVAL_MS);
		tahuClient.connect();
		awaitConnected();

		tahuClient.publish(TOPIC, payload(1), 1, false);
		server.awaitPublishes(1);
		server.dropConnection();
		awaitEvent("connectionLost");
		assertLostInsideTheConnectLoop();

		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m1"));
		Assert.assertEquals(events, Arrays.asList("handedBack 1", "connectionLost"));

		server.awaitConnections(2);
		awaitConnected();
		tahuClient.publish(TOPIC, payload(2), 1, false);
		server.awaitPublishes(2);
		Assert.assertEquals(server.publishes(), Arrays.asList("m1", "m2"), "not sent again by the MQTT client");
		tahuClient.setAutoReconnect(false);
		tahuClient.disconnect(0, 1, false, false, false);
		Assert.assertEquals(payloads(handedBack), Arrays.asList("m1", "m2"));
	}

	/** The client publishes its own LWT on a disconnect, and builds it again for every connection. */
	@Test(
			timeOut = TIMEOUT_MS)
	public void theClientsOwnLwtIsNotHandedBack() throws Exception {
		// The BIRTH is acknowledged; the message and the LWT behind it are not
		server.acknowledgeFirst = 1;
		tahuClient = new TahuClient(new MqttClientId("unacked-test", false), new MqttServerName("stand-in"),
				new MqttServerUrl("tcp://localhost:" + server.port()), null, null, true, 30, new Callback(), null,
				false, "unacked/state", "ONLINE".getBytes(StandardCharsets.UTF_8), "unacked/state",
				"OFFLINE".getBytes(StandardCharsets.UTF_8), 1, true);
		tahuClient.setUnacknowledgedPublishCallback(new Recorder());
		tahuClient.setAutoReconnect(false);
		tahuClient.connect();
		awaitConnected();
		server.awaitPublishes(1);

		tahuClient.publish(TOPIC, payload(1), 1, false);
		server.awaitPublishes(2);
		tahuClient.disconnect(0, 1, false, true, false);
		server.awaitPublishes(3);

		Assert.assertEquals(server.publishes(), Arrays.asList("ONLINE", "m1", "OFFLINE"));
		Assert.assertEquals(payloads(handedBack), Collections.singletonList("m1"));
	}

	/**
	 * That the connect loop was still running when the connection was lost, which is the case these tests are of.
	 * The loop sleeps {@link #RETRY_INTERVAL_MS} after it connects, so only a test thread stalled for that long
	 * between the connect and the loss can miss it - and then this says so, where the test would otherwise fail on
	 * what the other case hands back.
	 */
	private void assertLostInsideTheConnectLoop() throws Exception {
		Field retryLoopSession = TahuClient.class.getDeclaredField("retryLoopSession");
		retryLoopSession.setAccessible(true);
		Assert.assertNotNull(retryLoopSession.get(tahuClient), "the connect loop had ended before the loss");
	}

	private static int sizeOf(Map<?, ?> noted) {
		synchronized (noted) {
			return noted.size();
		}
	}

	private void connect(boolean cleanSession, boolean withCallback) throws Exception {
		connect(cleanSession, withCallback, 0);
	}

	private void connect(boolean cleanSession, boolean withCallback, int maxInflight) throws Exception {
		tahuClient = new TahuClient(new MqttClientId("unacked-test", false), new MqttServerName("stand-in"),
				new MqttServerUrl("tcp://localhost:" + server.port()), null, null, cleanSession, 30, new Callback(),
				null, false);
		if (withCallback) {
			tahuClient.setUnacknowledgedPublishCallback(new Recorder());
		}
		if (maxInflight > 0) {
			tahuClient.setMaxInflightMessages(maxInflight);
		}
		// The tests connect again themselves, so that each knows which connection it is looking at
		tahuClient.setAutoReconnect(false);
		tahuClient.connect();
		awaitConnected();
	}

	private void awaitConnected() throws Exception {
		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WAIT_MS);
		while (!tahuClient.isConnected()) {
			Assert.assertTrue(System.nanoTime() < deadline, "not connected in time");
			Thread.sleep(10);
		}
	}

	/** Waits until the client has had the acknowledgements, so a test does not drop the connection ahead of them. */
	private void awaitAcknowledged(int count) throws Exception {
		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WAIT_MS);
		int all = tahuClient.getMaxInflightMessages();
		while (all - tahuClient.getAvailablePublishPermits() != server.publishCountAboveQos0() - count) {
			Assert.assertTrue(System.nanoTime() < deadline, "not acknowledged in time");
			Thread.sleep(10);
		}
	}

	private void awaitEvent(String event) throws Exception {
		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WAIT_MS);
		while (!events.contains(event)) {
			Assert.assertTrue(System.nanoTime() < deadline, "no " + event + " in time: " + events);
			Thread.sleep(10);
		}
	}

	private static byte[] payload(int index) {
		return ("m" + index).getBytes(StandardCharsets.UTF_8);
	}

	private static List<String> payloads(List<UnacknowledgedPublish> messages) {
		List<String> payloads = new ArrayList<>();
		synchronized (messages) {
			for (UnacknowledgedPublish message : messages) {
				payloads.add(new String(message.getPayload(), StandardCharsets.UTF_8));
			}
		}
		return payloads;
	}

	private class Recorder implements UnacknowledgedPublishCallback {

		@Override
		public void publishesUnacknowledged(MqttServerName mqttServerName, MqttServerUrl mqttServerUrl,
				MqttClientId clientId, List<UnacknowledgedPublish> messages) {
			handedBack.addAll(messages);
			events.add("handedBack " + messages.size());
		}
	}

	private class Callback implements ClientCallback {

		@Override
		public void shutdown() {
		}

		@Override
		public void messageArrived(MqttServerName mqttServerName, MqttServerUrl mqttServerUrl, MqttClientId clientId,
				String topic, MqttMessage message) {
		}

		@Override
		public void connectionLost(MqttServerName mqttServerName, MqttServerUrl mqttServerUrl, MqttClientId clientId,
				Throwable cause) {
			events.add("connectionLost");
		}

		@Override
		public void connectComplete(boolean reconnect, MqttServerName mqttServerName, MqttServerUrl mqttServerUrl,
				MqttClientId clientId) {
		}
	}

	/**
	 * Just enough of an MQTT 3.1.1 Server: answers CONNECT, PINGREQ and SUBSCRIBE, records each PUBLISH and
	 * acknowledges the first {@link #acknowledgeFirst} above QoS 0 on each connection. One connection at a time.
	 */
	private static class StandInServer implements Runnable {

		private final ServerSocket serverSocket = new ServerSocket(0);
		private final List<String> publishes = new ArrayList<>();
		private final Thread thread = new Thread(this, "stand-in-mqtt-server");
		private volatile int acknowledgeFirst;
		/** True to keep each acknowledgement until {@link #releaseAcknowledgements()}. */
		private volatile boolean holdAcknowledgements;
		private final List<byte[]> heldAcknowledgements = new ArrayList<>();
		private volatile Socket socket;
		private int connections;
		private int publishCountAboveQos0;
		private int pubrels;

		private StandInServer() throws IOException {
			thread.setDaemon(true);
			thread.start();
		}

		private int port() {
			return serverSocket.getLocalPort();
		}

		private synchronized List<String> publishes() {
			return new ArrayList<>(publishes);
		}

		private synchronized int publishCountAboveQos0() {
			return publishCountAboveQos0;
		}

		private synchronized void awaitPublishes(int count) throws InterruptedException {
			long deadline = System.currentTimeMillis() + WAIT_MS;
			while (publishes.size() < count) {
				long remaining = deadline - System.currentTimeMillis();
				Assert.assertTrue(remaining > 0, "only " + publishes + " published in time");
				wait(remaining);
			}
		}

		private synchronized void awaitPubrels(int count) throws InterruptedException {
			long deadline = System.currentTimeMillis() + WAIT_MS;
			while (pubrels < count) {
				long remaining = deadline - System.currentTimeMillis();
				Assert.assertTrue(remaining > 0, "only " + pubrels + " PUBREL in time");
				wait(remaining);
			}
		}

		private synchronized void awaitConnections(int count) throws InterruptedException {
			long deadline = System.currentTimeMillis() + WAIT_MS;
			while (connections < count) {
				long remaining = deadline - System.currentTimeMillis();
				Assert.assertTrue(remaining > 0, "only " + connections + " connections in time");
				wait(remaining);
			}
		}

		/** Sends the acknowledgements held so far, and holds no more. */
		private void releaseAcknowledgements() throws IOException {
			OutputStream out = socket.getOutputStream();
			synchronized (heldAcknowledgements) {
				holdAcknowledgements = false;
				for (byte[] packet : heldAcknowledgements) {
					out.write(packet);
				}
				out.flush();
				heldAcknowledgements.clear();
			}
		}

		/** Closes the connection as a Server that has gone away does: no DISCONNECT, nothing acknowledged. */
		private void dropConnection() throws IOException {
			Socket current = socket;
			if (current != null) {
				current.close();
			}
		}

		private void close() throws IOException {
			serverSocket.close();
			dropConnection();
		}

		@Override
		public void run() {
			while (!serverSocket.isClosed()) {
				try (Socket accepted = serverSocket.accept()) {
					socket = accepted;
					serve(accepted);
				} catch (IOException e) {
					// The connection was dropped, or the test is over
				}
			}
		}

		private void serve(Socket accepted) throws IOException {
			DataInputStream in = new DataInputStream(accepted.getInputStream());
			OutputStream out = accepted.getOutputStream();
			int acknowledged = 0;
			while (true) {
				int header = in.readUnsignedByte();
				byte[] body = new byte[remainingLength(in)];
				in.readFully(body);
				switch (header >> 4) {
					case 1:
						// CONNACK, no session present, accepted
						write(out, 0x20, 0x02, 0x00, 0x00);
						synchronized (this) {
							connections++;
							notifyAll();
						}
						break;
					case 3:
						int qos = (header >> 1) & 0x03;
						int topicLength = ((body[0] & 0xFF) << 8) | (body[1] & 0xFF);
						int payloadStart = 2 + topicLength + (qos > 0 ? 2 : 0);
						synchronized (this) {
							publishes.add(new String(body, payloadStart, body.length - payloadStart,
									StandardCharsets.UTF_8));
							if (qos > 0) {
								publishCountAboveQos0++;
							}
							notifyAll();
						}
						if (qos > 0 && acknowledged < acknowledgeFirst) {
							acknowledged++;
							// PUBACK at QoS 1; at QoS 2 a PUBREC, and the PUBREL that answers it is left unanswered
							byte[] packet = { (byte) (qos == 1 ? 0x40 : 0x50), 0x02, body[2 + topicLength],
									body[3 + topicLength] };
							synchronized (heldAcknowledgements) {
								if (holdAcknowledgements) {
									heldAcknowledgements.add(packet);
								} else {
									out.write(packet);
									out.flush();
								}
							}
						}
						break;
					case 6:
						// PUBREL: the client has had the PUBREC. Not answered, so the exchange never finishes
						synchronized (this) {
							pubrels++;
							notifyAll();
						}
						break;
					case 8:
						// SUBACK granting QoS 1 to the one topic filter a test client subscribes to
						write(out, 0x90, 0x03, body[0], body[1], 0x01);
						break;
					case 12:
						write(out, 0xD0, 0x00);
						break;
					default:
						break;
				}
			}
		}

		private static void write(OutputStream out, int... bytes) throws IOException {
			byte[] packet = new byte[bytes.length];
			for (int i = 0; i < bytes.length; i++) {
				packet[i] = (byte) bytes[i];
			}
			out.write(packet);
			out.flush();
		}

		private static int remainingLength(DataInputStream in) throws IOException {
			int multiplier = 1;
			int value = 0;
			int digit;
			do {
				digit = in.readUnsignedByte();
				value += (digit & 127) * multiplier;
				multiplier *= 128;
			} while ((digit & 128) != 0);
			return value;
		}
	}
}
