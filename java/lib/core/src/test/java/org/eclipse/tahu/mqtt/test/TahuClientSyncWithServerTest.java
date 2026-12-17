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

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.eclipse.paho.client.mqttv3.IMqttActionListener;
import org.eclipse.paho.client.mqttv3.IMqttAsyncClient;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.IMqttToken;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttWireMessage;
import org.eclipse.tahu.exception.TahuException;
import org.eclipse.tahu.mqtt.ClientCallback;
import org.eclipse.tahu.mqtt.MqttClientId;
import org.eclipse.tahu.mqtt.MqttServerName;
import org.eclipse.tahu.mqtt.MqttServerUrl;
import org.eclipse.tahu.mqtt.TahuClient;
import org.eclipse.tahu.mqtt.TahuMqttAsyncClient;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * {@link TahuClient#syncWithServer(String, long)} against a fake Paho client, so a test decides when a queued message
 * is written and when the UNSUBACK arrives.
 */
public class TahuClientSyncWithServerTest {

	private static final String TOPIC = "sync/topic";

	private static final long TIMEOUT_MS = 10000;

	/* Long enough that a call which should still be waiting is seen to be, short enough to keep the suite quick. */
	private static final long STILL_WAITING_MS = 300;

	private TahuClient tahuClient;
	private FakeSession session;

	@BeforeMethod
	public void setUp() throws Exception {
		tahuClient = new TahuClient(new MqttClientId("test-client", false), new MqttServerName("test-server"),
				new MqttServerUrl("tcp://localhost:1883"), null, null, true, 30, new NoOpCallback(), null, false);
		session = new FakeSession();
		setClient(session);
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void answeredAtOnceWhenNothingIsQueued() throws Exception {
		session.answerUnsubscribe = true;

		Assert.assertTrue(tahuClient.syncWithServer(TOPIC, 2000));
		Assert.assertEquals(session.sent, Collections.singletonList("UNSUBSCRIBE " + TOPIC));
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void notSentWhenTheClientIsNotConnected() throws Exception {
		session.connected = false;

		Assert.assertFalse(tahuClient.syncWithServer(TOPIC, 2000));
		Assert.assertTrue(session.sent.isEmpty(), "sent: " + session.sent);
	}

	/**
	 * The MQTT client sends an UNSUBSCRIBE ahead of the PUBLISH messages it has queued, so one sent while a message
	 * is still queued would be answered before the MQTT Server had seen that message.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void theUnsubscribeWaitsForTheLastMessageToBeWritten() throws Exception {
		session.answerUnsubscribe = true;
		tahuClient.publish("data/a", "a".getBytes(), 0, false);
		tahuClient.publish("data/b", "b".getBytes(), 0, false);

		AtomicReference<Boolean> result = new AtomicReference<>();
		Thread caller = syncOnThread(result, 5000);
		Thread.sleep(STILL_WAITING_MS);
		Assert.assertEquals(session.sent(), listOf("PUBLISH data/a", "PUBLISH data/b"),
				"the UNSUBSCRIBE went out while a message was still queued");
		Assert.assertNull(result.get());

		session.publishTokens.get(1).complete();
		caller.join();

		Assert.assertEquals(result.get(), Boolean.TRUE);
		Assert.assertEquals(session.sent(), listOf("PUBLISH data/a", "PUBLISH data/b", "UNSUBSCRIBE " + TOPIC));
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void falseWhenTheLastMessageIsNotWrittenInTime() throws Exception {
		session.answerUnsubscribe = true;
		tahuClient.publish("data/a", "a".getBytes(), 0, false);

		Assert.assertFalse(tahuClient.syncWithServer(TOPIC, STILL_WAITING_MS));
		Assert.assertEquals(session.sent(), listOf("PUBLISH data/a"), "no UNSUBSCRIBE without the message before it");
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void waitsForTheUnsuback() throws Exception {
		AtomicReference<Boolean> result = new AtomicReference<>();
		Thread caller = syncOnThread(result, 5000);
		Thread.sleep(STILL_WAITING_MS);
		Assert.assertEquals(session.sent(), listOf("UNSUBSCRIBE " + TOPIC));
		Assert.assertNull(result.get(), "returned before the MQTT Server answered");

		session.unsubscribeTokens.get(0).complete();
		caller.join();

		Assert.assertEquals(result.get(), Boolean.TRUE);
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void falseWhenTheUnsubackDoesNotComeInTime() throws Exception {
		Assert.assertFalse(tahuClient.syncWithServer(TOPIC, STILL_WAITING_MS));
		Assert.assertEquals(session.sent(), listOf("UNSUBSCRIBE " + TOPIC));
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void falseWhenTheConnectionIsLostBeforeTheUnsuback() throws Exception {
		AtomicReference<Boolean> result = new AtomicReference<>();
		Thread caller = syncOnThread(result, 5000);
		Thread.sleep(STILL_WAITING_MS);

		session.unsubscribeTokens.get(0).fail(new MqttException(MqttException.REASON_CODE_CONNECTION_LOST));
		caller.join();

		Assert.assertEquals(result.get(), Boolean.FALSE);
	}

	/** A message left unwritten by a session that has gone says nothing about the one that replaced it. */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aMessageOfAnEarlierSessionIsNotWaitedFor() throws Exception {
		tahuClient.publish("data/a", "a".getBytes(), 0, false);
		FakeSession next = new FakeSession();
		next.answerUnsubscribe = true;
		setClient(next);

		Assert.assertTrue(tahuClient.syncWithServer(TOPIC, 2000));
		Assert.assertEquals(next.sent(), listOf("UNSUBSCRIBE " + TOPIC));
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void aMessageAlreadyWrittenCostsNoWait() throws Exception {
		session.answerUnsubscribe = true;
		tahuClient.publish("data/a", "a".getBytes(), 0, false);
		session.publishTokens.get(0).complete();

		Assert.assertTrue(tahuClient.syncWithServer(TOPIC, 2000));
		Assert.assertEquals(session.sent(), listOf("PUBLISH data/a", "UNSUBSCRIBE " + TOPIC));
	}

	@Test(
			timeOut = TIMEOUT_MS,
			expectedExceptions = TahuException.class)
	public void anInvalidTopicFilterIsRefused() throws Exception {
		session.rejectTopicFilter = true;

		tahuClient.syncWithServer("bad/#/filter", 2000);
	}

	private Thread syncOnThread(AtomicReference<Boolean> result, long timeoutMillis) {
		Thread caller = new Thread(() -> {
			try {
				result.set(tahuClient.syncWithServer(TOPIC, timeoutMillis));
			} catch (TahuException e) {
				throw new IllegalStateException(e);
			}
		}, "sync-caller");
		caller.setDaemon(true);
		caller.start();
		return caller;
	}

	private void setClient(FakeSession fakeSession) throws Exception {
		Field field = TahuClient.class.getDeclaredField("client");
		field.setAccessible(true);
		field.set(tahuClient, fakeSession);
	}

	private static List<String> listOf(String... entries) {
		List<String> list = new ArrayList<>();
		Collections.addAll(list, entries);
		return list;
	}

	/** A Paho client that records what it is asked to send and completes nothing until it is told to. */
	private static class FakeSession extends TahuMqttAsyncClient {

		private final List<String> sent = new ArrayList<>();
		private final List<FakeToken> publishTokens = new ArrayList<>();
		private final List<FakeToken> unsubscribeTokens = new ArrayList<>();
		private volatile boolean connected = true;
		private volatile boolean answerUnsubscribe;
		private volatile boolean rejectTopicFilter;

		private FakeSession() throws MqttException {
			super("tcp://localhost:1883", "test-client", null);
		}

		private synchronized List<String> sent() {
			return new ArrayList<>(sent);
		}

		@Override
		public boolean isConnected() {
			return connected;
		}

		@Override
		public synchronized IMqttDeliveryToken publish(String topic, byte[] payload, int qos, boolean retained) {
			sent.add("PUBLISH " + topic);
			FakeToken token = new FakeToken();
			publishTokens.add(token);
			return token;
		}

		@Override
		public synchronized IMqttToken unsubscribe(String topicFilter) {
			if (rejectTopicFilter) {
				throw new IllegalArgumentException("Invalid topic filter");
			}
			sent.add("UNSUBSCRIBE " + topicFilter);
			FakeToken token = new FakeToken();
			unsubscribeTokens.add(token);
			if (answerUnsubscribe) {
				token.complete();
			}
			return token;
		}
	}

	/** A token that completes when the test says so, and times out as Paho's does. */
	private static class FakeToken implements IMqttDeliveryToken {

		private final CountDownLatch done = new CountDownLatch(1);
		private volatile MqttException exception;

		private void complete() {
			done.countDown();
		}

		private void fail(MqttException cause) {
			exception = cause;
			done.countDown();
		}

		@Override
		public void waitForCompletion() throws MqttException {
			waitForCompletion(-1);
		}

		@Override
		public void waitForCompletion(long timeout) throws MqttException {
			try {
				if (timeout < 0) {
					done.await();
				} else if (!done.await(timeout, TimeUnit.MILLISECONDS)) {
					throw new MqttException(MqttException.REASON_CODE_CLIENT_TIMEOUT);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new MqttException(e);
			}
			if (exception != null) {
				throw exception;
			}
		}

		@Override
		public boolean isComplete() {
			return done.getCount() == 0;
		}

		@Override
		public MqttException getException() {
			return exception;
		}

		@Override
		public int getMessageId() {
			return 0;
		}

		@Override
		public MqttMessage getMessage() {
			return null;
		}

		@Override
		public void setActionCallback(IMqttActionListener listener) {
		}

		@Override
		public IMqttActionListener getActionCallback() {
			return null;
		}

		@Override
		public IMqttAsyncClient getClient() {
			return null;
		}

		@Override
		public String[] getTopics() {
			return new String[0];
		}

		@Override
		public void setUserContext(Object userContext) {
		}

		@Override
		public Object getUserContext() {
			return null;
		}

		@Override
		public int[] getGrantedQos() {
			return new int[0];
		}

		@Override
		public boolean getSessionPresent() {
			return false;
		}

		@Override
		public MqttWireMessage getResponse() {
			return null;
		}
	}

	private static class NoOpCallback implements ClientCallback {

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
		}

		@Override
		public void connectComplete(boolean reconnect, MqttServerName mqttServerName, MqttServerUrl mqttServerUrl,
				MqttClientId clientId) {
		}
	}
}
