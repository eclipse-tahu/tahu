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

import java.util.List;

/**
 * Receives the messages a {@link TahuClient} published above QoS 0 that were still unacknowledged when their
 * connection ended, so the application can hand them on to be stored or published again: the ones that had been
 * sent, and the ones still waiting in the publish buffer. Without one those messages are lost: a TahuClient builds a new MQTT client
 * for every connection, which knows nothing of what the old one sent, and it never sends on one connection what was
 * queued for another.
 *
 * Set with {@link TahuClient#setUnacknowledgedPublishCallback(UnacknowledgedPublishCallback)}.
 */
public interface UnacknowledgedPublishCallback {

	/**
	 * Called when a connection has ended with messages unacknowledged: before
	 * {@link ClientCallback#connectionLost(MqttServerName, MqttServerUrl, MqttClientId, Throwable)} when the connection
	 * was lost, and otherwise once the MQTT client has been closed by a disconnect or ahead of the next connect.
	 *
	 * There is one case in which the connection has not ended: a message waiting in the publish buffer that could not
	 * be sent, however often it was tried, is handed back on its own while the client is still connected. It was never
	 * sent ({@link UnacknowledgedPublish#isSent()} is false), and the client will not try it again.
	 *
	 * The MQTT Server may have received any of the messages that were sent ({@link UnacknowledgedPublish#isSent()})
	 * and acted on them: only its acknowledgement is known to be missing. Publishing one again can therefore deliver
	 * it twice, at QoS 2 as well, because it goes out as a new message and not as a retransmission. A QoS 2 message
	 * the MQTT Server has confirmed receiving, but whose exchange was not finished, is among them.
	 *
	 * The next connection may be made long after a message was published;
	 * {@link UnacknowledgedPublish#getPublishedTime()} says when that was. An application should not publish a command
	 * or a write again unless it is still wanted by then.
	 *
	 * Called on the thread that ended the connection, which may be one of the MQTT client's own. A client makes these
	 * calls one at a time, never on two threads at once, and the client's next connect waits for a call to return. An
	 * implementation must not block, and must not publish on, connect or disconnect this client from within the call:
	 * it should only take the messages, and leave storing or publishing them to a thread of its own.
	 *
	 * @param mqttServerName the MQTT Server name
	 * @param mqttServerUrl the MQTT Server URL
	 * @param clientId the MQTT Client ID
	 * @param messages the unacknowledged messages, never empty: the ones that were sent, oldest first, then the ones
	 *            that were not, oldest first
	 */
	public void publishesUnacknowledged(MqttServerName mqttServerName, MqttServerUrl mqttServerUrl,
			MqttClientId clientId, List<UnacknowledgedPublish> messages);
}
