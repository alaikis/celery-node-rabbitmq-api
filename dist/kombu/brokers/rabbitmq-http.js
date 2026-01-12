"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
const message_1 = require("../message");
class RabbitMQHTTPMessage extends message_1.Message {
    constructor(payload) {
        super(payload.payload, payload.properties.contentType, payload.properties.contentEncoding, payload.properties, payload.properties.headers);
    }
}
class RabbitMQHTTPBroker {
    /**
     * RabbitMQ HTTP API broker class
     * @constructor RabbitMQHTTPBroker
     * @param {string} url the connection string of rabbitmq http api
     * @param {object} opts the options object for rabbitmq http api
     * @param {string} queue optional. the queue to connect to.
     */
    constructor(url, opts, queue = "celery") {
        this.queue = queue;
        this.url = url;
        this.opts = opts || {};
        this.vhost = this.opts.vhost || "/";
        this.username = this.opts.username || "guest";
        this.password = this.opts.password || "guest";
        this.auth = btoa(`${this.username}:${this.password}`);
        this.baseUrl = this.url.replace(/\/+$/, "");
        this.vhostEncoded = encodeURIComponent(this.vhost);
    }
    /**
     * @method RabbitMQHTTPBroker#isReady
     * @returns {Promise} promises that continues if rabbitmq http api connected.
     */
    isReady() {
        return new Promise((resolve, reject) => {
            fetch(`${this.baseUrl}/api/overview`, {
                headers: {
                    "Authorization": `Basic ${this.auth}`
                }
            })
                .then(response => {
                    if (response.ok) {
                        resolve();
                    } else {
                        reject(new Error(`Failed to connect to RabbitMQ HTTP API: ${response.statusText}`));
                    }
                })
                .catch(err => reject(err));
        });
    }
    /**
     * @method RabbitMQHTTPBroker#disconnect
     * @returns {Promise} promises that continues if rabbitmq http api disconnected.
     */
    disconnect() {
        // HTTP API doesn't require persistent connections
        return Promise.resolve();
    }
    /**
     * @method RabbitMQHTTPBroker#publish
     *
     * @returns {Promise}
     */
    publish(body, exchange, routingKey, headers, properties) {
        const messageBody = JSON.stringify(body);
        const contentType = "application/json";
        const contentEncoding = "utf-8";
        const publishUrl = `${this.baseUrl}/api/exchanges/${this.vhostEncoded}/${exchange || "amq.default"}/publish`;
        return fetch(publishUrl, {
            method: "POST",
            headers: {
                "Authorization": `Basic ${this.auth}`,
                "Content-Type": "application/json"
            },
            body: JSON.stringify({
                properties: Object.assign({}, properties, {
                    contentType,
                    contentEncoding,
                    headers
                }),
                routing_key: routingKey || this.queue,
                payload: messageBody,
                payload_encoding: "string"
            })
        })
            .then(response => {
                if (response.ok) {
                    return response.json();
                } else {
                    throw new Error(`Failed to publish message: ${response.statusText}`);
                }
            })
            .then(data => {
                if (!data.routed) {
                    throw new Error("Message was not routed to any queue");
                }
                return data;
            });
    }
    /**
     * @method RabbitMQHTTPBroker#subscribe
     * @param {String} queue
     * @param {Function} callback
     * @returns {Promise}
     */
    subscribe(queue, callback) {
        const queueName = queue || this.queue;
        const getMessages = () => {
            const getUrl = `${this.baseUrl}/api/queues/${this.vhostEncoded}/${queueName}/get`;
            return fetch(getUrl, {
                method: "POST",
                headers: {
                    "Authorization": `Basic ${this.auth}`,
                    "Content-Type": "application/json"
                },
                body: JSON.stringify({
                    count: 1,
                    ackmode: "ack_requeue_false",
                    encoding: "auto"
                })
            })
                .then(response => {
                    if (response.ok) {
                        return response.json();
                    } else {
                        throw new Error(`Failed to get messages: ${response.statusText}`);
                    }
                })
                .then(messages => {
                    if (messages.length > 0) {
                        const message = messages[0];
                        // Parse the payload if it's JSON
                        if (message.properties.contentType === "application/json" && message.payload_encoding === "string") {
                            try {
                                message.payload = JSON.parse(message.payload);
                            } catch (e) {
                                // Ignore parsing errors
                            }
                        }
                        callback(new RabbitMQHTTPMessage(message));
                    }
                    // Continue polling
                    setTimeout(getMessages, this.opts.pollInterval || 1000);
                })
                .catch(err => {
                    console.error("Error consuming messages:", err);
                    // Continue polling even after errors
                    setTimeout(getMessages, this.opts.pollInterval || 1000);
                });
        };
        // Start polling
        getMessages();
        return Promise.resolve();
    }
}
exports.default = RabbitMQHTTPBroker;