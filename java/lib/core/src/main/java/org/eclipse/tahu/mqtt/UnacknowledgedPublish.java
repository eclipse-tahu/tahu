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

package org.eclipse.tahu.mqtt;

/**
 * A message published above QoS 0 that the MQTT Server had not acknowledged when its connection ended: one that was
 * sent, or one that was still waiting in the publish buffer. Handed to an {@link UnacknowledgedPublishCallback}.
 */
public final class UnacknowledgedPublish {

	private final String topic;
	private final byte[] payload;
	private final int qos;
	private final boolean retained;
	private final boolean sent;
	private final long publishedTime;

	/** As the other constructor, published now. */
	public UnacknowledgedPublish(String topic, byte[] payload, int qos, boolean retained, boolean sent) {
		this(topic, payload, qos, retained, sent, System.currentTimeMillis());
	}

	/**
	 * @param publishedTime when the application published the message, in milliseconds since the epoch
	 */
	public UnacknowledgedPublish(String topic, byte[] payload, int qos, boolean retained, boolean sent,
			long publishedTime) {
		this.topic = topic;
		this.payload = payload;
		this.qos = qos;
		this.retained = retained;
		this.sent = sent;
		this.publishedTime = publishedTime;
	}

	public String getTopic() {
		return topic;
	}

	/**
	 * @return the payload as it was given to {@link TahuClient#publish(String, byte[], int, boolean)}: the same array,
	 *         not a copy
	 */
	public byte[] getPayload() {
		return payload;
	}

	public int getQos() {
		return qos;
	}

	public boolean isRetained() {
		return retained;
	}

	/**
	 * @return true if the message was handed to the MQTT client, so the MQTT Server may have received it; false if it
	 *         was still waiting in the publish buffer, and the MQTT Server cannot have
	 */
	public boolean isSent() {
		return sent;
	}

	/**
	 * @return when the application published the message, in milliseconds since the epoch: when it called
	 *         {@link TahuClient#publish(String, byte[], int, boolean)}, also for a message that then waited in the
	 *         publish buffer. An application can tell from it how old a message is before publishing it again
	 */
	public long getPublishedTime() {
		return publishedTime;
	}

	@Override
	public String toString() {
		return "UnacknowledgedPublish [topic=" + topic + ", payloadLength=" + (payload == null ? 0 : payload.length)
				+ ", qos=" + qos + ", retained=" + retained + ", sent=" + sent + ", publishedTime="
				+ publishedTime + "]";
	}
}
