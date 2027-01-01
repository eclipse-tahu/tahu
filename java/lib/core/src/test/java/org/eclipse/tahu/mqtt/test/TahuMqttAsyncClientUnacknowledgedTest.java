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
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.tahu.mqtt.TahuMqttAsyncClient;
import org.eclipse.tahu.mqtt.UnacknowledgedPublish;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The unacknowledged messages a {@link TahuMqttAsyncClient} notes, where the acknowledgement of one races the noting
 * of it. No connection is made: the delivery tokens are stand-ins that are complete when a test says so.
 */
public class TahuMqttAsyncClientUnacknowledgedTest {

	private static final long TIMEOUT_MS = 30000;

	private TahuMqttAsyncClient client;

	@BeforeMethod
	public void setUp() throws Exception {
		client = new TahuMqttAsyncClient("tcp://localhost:1883", "unacked-noting-test", null);
	}

	@AfterMethod
	public void tearDown() throws Exception {
		client.close();
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void aMessageNotYetAcknowledgedIsTakenOnceOldestFirst() throws Exception {
		track(token(new AtomicBoolean()), 1);
		track(token(new AtomicBoolean()), 2);

		Assert.assertEquals(payloads(takeUnacknowledged()), Arrays.asList("m1", "m2"));
		Assert.assertTrue(takeUnacknowledged().isEmpty());
		Assert.assertEquals(notedCount(), 0);
	}

	@Test(
			timeOut = TIMEOUT_MS)
	public void anAcknowledgedMessageIsNotTaken() throws Exception {
		IMqttDeliveryToken first = token(new AtomicBoolean());
		track(first, 1);
		track(token(new AtomicBoolean()), 2);
		acknowledged(first);

		Assert.assertEquals(notedCount(), 1);
		Assert.assertEquals(payloads(takeUnacknowledged()), Arrays.asList("m2"));
	}

	/**
	 * The acknowledgement can arrive before the message is noted. Nothing would report it again, so the message
	 * must not stay noted for as long as the client lives.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aMessageAcknowledgedBeforeItIsNotedIsNotKept() throws Exception {
		track(token(new AtomicBoolean(true)), 1);

		Assert.assertEquals(notedCount(), 0, "noted for good");
		Assert.assertEquals(notedMap().size(), 0);
		Assert.assertTrue(takeUnacknowledged().isEmpty());
	}

	/**
	 * A message can be acknowledged between being noted and being taken without the client having been told yet. The
	 * MQTT Server has it, so it is not one to publish again.
	 */
	@Test(
			timeOut = TIMEOUT_MS)
	public void aMessageAcknowledgedAfterItIsNotedIsNotTakenEvenIfTheClientWasNotTold() throws Exception {
		AtomicBoolean complete = new AtomicBoolean();
		track(token(complete), 1);
		track(token(new AtomicBoolean()), 2);
		Assert.assertEquals(notedCount(), 2);

		complete.set(true);

		Assert.assertEquals(payloads(takeUnacknowledged()), Arrays.asList("m2"));
		Assert.assertEquals(notedCount(), 0);
	}

	/** A delivery token that is complete when the flag says so. Each is equal only to itself, as a real one is. */
	private static IMqttDeliveryToken token(AtomicBoolean complete) {
		return (IMqttDeliveryToken) Proxy.newProxyInstance(IMqttDeliveryToken.class.getClassLoader(),
				new Class<?>[] { IMqttDeliveryToken.class }, (proxy, method, args) -> {
					switch (method.getName()) {
						case "isComplete":
							return complete.get();
						case "equals":
							return proxy == args[0];
						case "hashCode":
							return System.identityHashCode(proxy);
						case "toString":
							return "token " + System.identityHashCode(proxy);
						default:
							throw new UnsupportedOperationException(method.getName());
					}
				});
	}

	private void track(IMqttDeliveryToken token, int index) throws Exception {
		Method trackUnacknowledged = TahuMqttAsyncClient.class.getDeclaredMethod("trackUnacknowledged",
				IMqttDeliveryToken.class, UnacknowledgedPublish.class);
		trackUnacknowledged.setAccessible(true);
		trackUnacknowledged.invoke(client, token, new UnacknowledgedPublish("unacked/data",
				("m" + index).getBytes(StandardCharsets.UTF_8), 1, false, true, System.currentTimeMillis()));
	}

	private void acknowledged(IMqttDeliveryToken token) throws Exception {
		Method acknowledged = TahuMqttAsyncClient.class.getDeclaredMethod("acknowledged", IMqttDeliveryToken.class);
		acknowledged.setAccessible(true);
		acknowledged.invoke(client, token);
	}

	@SuppressWarnings("unchecked")
	private List<UnacknowledgedPublish> takeUnacknowledged() throws Exception {
		Method takeUnacknowledged = TahuMqttAsyncClient.class.getDeclaredMethod("takeUnacknowledged");
		takeUnacknowledged.setAccessible(true);
		return (List<UnacknowledgedPublish>) takeUnacknowledged.invoke(client);
	}

	private Map<?, ?> notedMap() throws Exception {
		Field unacknowledged = TahuMqttAsyncClient.class.getDeclaredField("unacknowledged");
		unacknowledged.setAccessible(true);
		return (Map<?, ?>) unacknowledged.get(client);
	}

	private int notedCount() throws Exception {
		Field noted = TahuMqttAsyncClient.class.getDeclaredField("noted");
		noted.setAccessible(true);
		return (Integer) noted.get(client);
	}

	private static List<String> payloads(List<UnacknowledgedPublish> messages) {
		List<String> payloads = new ArrayList<>();
		for (UnacknowledgedPublish message : messages) {
			payloads.add(new String(message.getPayload(), StandardCharsets.UTF_8));
		}
		return payloads;
	}
}
