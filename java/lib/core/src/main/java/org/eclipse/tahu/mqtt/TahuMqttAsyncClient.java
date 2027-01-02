/*
 * Licensed Materials - Property of Cirrus Link Solutions
 * Copyright (c) 2018 Cirrus Link Solutions LLC - All Rights Reserved
 * Unauthorized copying of this file, via any medium is strictly prohibited
 * Proprietary and confidential
 */
package org.eclipse.tahu.mqtt;

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ScheduledExecutorService;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttClientPersistence;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttPingSender;
import org.eclipse.paho.client.mqttv3.internal.HighResolutionTimer;

public class TahuMqttAsyncClient extends MqttAsyncClient {

	private final Date clientInitDateTime = new Date();

	/*
	 * The messages above QoS 0 handed to this client that the MQTT Server has not acknowledged, in the order they
	 * were handed over. Held here, with the client they were sent on, so that what one connection left unacknowledged
	 * can never be taken for another's. Guarded by itself.
	 */
	private final Map<IMqttDeliveryToken, UnacknowledgedPublish> unacknowledged = new LinkedHashMap<>();

	/*
	 * How many messages are noted in unacknowledged. Written holding its lock, and read without it so that an
	 * acknowledgement costs no lock on a client that has noted nothing: one with no callback for these messages, or
	 * one that publishes at QoS 0 only.
	 */
	private volatile int noted;

	public TahuMqttAsyncClient(String serverURI, String clientId, MqttClientPersistence persistence,
			MqttPingSender pingSender, ScheduledExecutorService executorService,
			HighResolutionTimer highResolutionTimer) throws MqttException {
		super(serverURI, clientId, persistence, pingSender, executorService, highResolutionTimer);
	}

	public TahuMqttAsyncClient(String serverURI, String clientId, MqttClientPersistence persistence,
			MqttPingSender pingSender, ScheduledExecutorService executorService) throws MqttException {
		super(serverURI, clientId, persistence, pingSender, executorService);
	}

	public TahuMqttAsyncClient(String serverURI, String clientId, MqttClientPersistence persistence,
			MqttPingSender pingSender) throws MqttException {
		super(serverURI, clientId, persistence, pingSender);
	}

	public TahuMqttAsyncClient(String serverURI, String clientId, MqttClientPersistence persistence)
			throws MqttException {
		super(serverURI, clientId, persistence);
	}

	public TahuMqttAsyncClient(String serverURI, String clientId) throws MqttException {
		super(serverURI, clientId);
	}

	/**
	 * Notes a message this client has accepted above QoS 0, until {@link #acknowledged(IMqttDeliveryToken)} or
	 * {@link #takeUnacknowledged()}.
	 */
	void trackUnacknowledged(IMqttDeliveryToken token, UnacknowledgedPublish message) {
		synchronized (unacknowledged) {
			unacknowledged.put(token, message);
			noted = unacknowledged.size();
		}
		// The acknowledgement can arrive before the message is noted, and nothing would then remove it for as long as
		// this client lives
		if (token.isComplete()) {
			acknowledged(token);
		}
	}

	/** Forgets a message the MQTT Server has acknowledged. */
	void acknowledged(IMqttDeliveryToken token) {
		if (noted == 0) {
			// Nothing to forget. A message being noted right now checks for its own acknowledgement afterwards
			return;
		}
		synchronized (unacknowledged) {
			unacknowledged.remove(token);
			noted = unacknowledged.size();
		}
	}

	/**
	 * Removes and returns the messages still unacknowledged, oldest first. One acknowledged while this runs may be
	 * returned as well.
	 */
	List<UnacknowledgedPublish> takeUnacknowledged() {
		List<UnacknowledgedPublish> messages = new ArrayList<>();
		synchronized (unacknowledged) {
			for (Map.Entry<IMqttDeliveryToken, UnacknowledgedPublish> entry : unacknowledged.entrySet()) {
				if (!entry.getKey().isComplete()) {
					messages.add(entry.getValue());
				}
			}
			unacknowledged.clear();
			noted = 0;
		}
		return messages;
	}

	public Date getClientInitDateTime() {
		return clientInitDateTime;
	}

	public Properties getClientCommsDebug() {
		if (comms != null) {
			return comms.getDebug();
		} else {
			return null;
		}
	}

	public Properties getClientStateDebug() {
		if (comms != null && comms.getClientState() != null) {
			return comms.getClientState().getDebug();
		} else {
			return null;
		}
	}

	public Properties getConOptions() {
		if (comms != null) {
			return comms.getConOptions().getDebug();
		} else {
			return null;
		}
	}
}
