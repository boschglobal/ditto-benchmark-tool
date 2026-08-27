/*
 * Copyright (c) 2026 Contributors to the Eclipse Foundation
 *
 * See the NOTICE file(s) distributed with this work for additional
 * information regarding copyright ownership.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0
 *
 * SPDX-License-Identifier: EPL-2.0
 */

import { Kafka, Producer, Consumer, Admin, logLevel, Partitioners, KafkaMessage, AssignerProtocol } from 'kafkajs';
import {
    getConfig,
    DEVICE_ID_HEADER,
    CREATE_THING_HEADER,
    DITTO_MESSAGE_HEADER
} from './common';
import { randomUUID } from 'crypto';
import { debugLog, parseDuration } from './utils';
import { getKafkaBootstrapServers, getThingId } from './config';

const DITTO_COMMANDS_MODIFY_TOPIC_PATH = 'things/twin/commands/modify';
const THING_PERSISTED_ACK = 'twin-persisted';

// Internal safety guards (unreachable Kafka, group join never happening), not operational settings.
const CONSUMER_START_TIMEOUT_MS = 30000;
const GROUP_ASSIGN_TIMEOUT_MS = 30000;
const GROUP_ASSIGN_POLL_MS = 500;

/** Actual partition counts of the create/update topics, as observed on the broker. */
export interface TopicPartitionCounts {
    source: number;
    reply: number;
}

interface BatchResolver {
    thingIds: Set<string>;
    resolve: () => void;
    reject: (error: Error) => void;
    timeout: NodeJS.Timeout;
}

let kafka: Kafka | undefined;
let producer: Producer | undefined;
let consumer: Consumer | undefined;
let admin: Admin | undefined;
let consumerRunning = false;
let currentConsumerGroupId: string | null = null;
let currentBatchResolvers = new Map<number, BatchResolver>();
let interrupted = false;

/**
 * Set interrupt flag to stop ongoing thing creation
 */
function setInterrupted(): void {
    interrupted = true;
    // Reject any pending batch resolvers
    for (const [batchId, resolver] of currentBatchResolvers.entries()) {
        clearTimeout(resolver.timeout);
        resolver.reject(new Error('Interrupted by signal'));
    }
    currentBatchResolvers.clear();
}

/**
 * Check if interrupted
 */
function isInterrupted(): boolean {
    return interrupted;
}

function getKafkaClient(): Kafka {
    if (!kafka) {
        const config = getConfig();
        const brokers = getKafkaBootstrapServers(config);
        debugLog(`[Kafka] Creating client with brokers: ${JSON.stringify(brokers)}`);
        kafka = new Kafka({
            clientId: 'ditto-benchmark',
            brokers: brokers,
            logLevel: getConfig().connections.kafka.logging.producer ? logLevel.WARN : logLevel.INFO
        });
    }
    return kafka;
}

async function initializeProducer(): Promise<Producer> {
    if (!producer) {
        producer = getKafkaClient().producer({
            createPartitioner: Partitioners.DefaultPartitioner
        });
        await producer.connect();
        debugLog('[Kafka] Producer connected');
    }
    return producer;
}

async function initializeConsumer(): Promise<Consumer> {
    if (!consumer) {
        const kafkaTopicsConfig = getConfig().connections.kafka.topics.createUpdateThing;
        const uniqueGroupId = `${kafkaTopicsConfig.consumerGroupId}-${randomUUID()}`;
        currentConsumerGroupId = uniqueGroupId;

        debugLog(`[Kafka] Initializing consumer, group: ${uniqueGroupId}, topic: ${kafkaTopicsConfig.reply.name}`);

        consumer = getKafkaClient().consumer({
            groupId: uniqueGroupId
        });

        await consumer.connect();
        await consumer.subscribe({
            topic: kafkaTopicsConfig.reply.name,
            fromBeginning: false
        });
        debugLog('[Kafka] Consumer connected and subscribed');
    }
    return consumer;
}

/**
 * Start the reply-topic consumer and resolve only once it is guaranteed to receive every message
 * produced from now on:
 *  (a) GROUP_JOIN reported all `replyPartitions` partitions of the reply topic assigned to this
 *      (single-member) group, and
 *  (b) a subsequent FETCH fired - kafkajs resolves the fetch offsets of ALL assigned partitions
 *      before emitting the first FETCH, so anything produced after that point is fetched.
 * Both listeners are attached BEFORE run() so no event can be missed.
 *
 * The timeout is an internal safety guard (unreachable Kafka, group join failure), not a
 * configurable operational timeout.
 */
async function startConsumer(consumer: Consumer, replyPartitions: number): Promise<void> {
    if (consumerRunning) return;
    consumerRunning = true;

    const replyTopic = getConfig().connections.kafka.topics.createUpdateThing.reply.name;
    const { GROUP_JOIN, FETCH } = consumer.events;

    let rejectReady: (err: Error) => void = () => {};
    const ready = new Promise<void>((resolve, reject) => {
        let assigned = false;
        let assignedPartitions: number[] = [];
        const removers: Array<() => void> = [];
        let settled = false;
        const done = (err?: Error) => {
            if (settled) return;
            settled = true;
            clearTimeout(timeout);
            removers.forEach(remove => remove());
            if (err) reject(err); else resolve();
        };
        rejectReady = done;
        const timeout = setTimeout(() => done(new Error(
            `Timeout (${CONSUMER_START_TIMEOUT_MS}ms) waiting for the reply consumer: assigned ${replyTopic} ` +
            `partitions [${assignedPartitions}], expected ${replyPartitions}` +
            (assigned ? ' - group joined but no fetch happened' : ''))), CONSUMER_START_TIMEOUT_MS);

        removers.push(consumer.on(GROUP_JOIN, (event: any) => {
            assignedPartitions = event.payload?.memberAssignment?.[replyTopic] ?? [];
            assigned = new Set(assignedPartitions).size >= replyPartitions;
            debugLog(`[Kafka] Consumer joined group, assigned ${replyTopic} partitions: [${assignedPartitions}]`);
        }));
        removers.push(consumer.on(FETCH, () => {
            if (assigned) {
                debugLog('[Kafka] Consumer ready (group joined, offsets resolved, fetching)');
                done();
            }
        }));
    });

    consumer.run({
        eachMessage: async ({ topic, partition, message } : { topic: string, partition: number, message: KafkaMessage }) => {
            try {
                debugLog(`[Kafka] Message from ${topic}:${partition}, offset: ${message.offset}`);

                const event = JSON.parse(message.value!.toString());
                const thingId = event.thingId || event.value?.thingId;

                for (const [batchId, resolver] of currentBatchResolvers.entries()) {
                    if (thingId && resolver.thingIds.has(thingId)) {
                        resolver.thingIds.delete(thingId);

                        debugLog(`[Kafka] Thing created: ${thingId} (batch ${batchId}: ${resolver.thingIds.size} remaining)`);

                        if (resolver.thingIds.size === 0) {
                            clearTimeout(resolver.timeout);
                            currentBatchResolvers.delete(batchId);
                            resolver.resolve();
                        }
                        break;
                    }
                }
            } catch (err: any) {
                console.error('[Kafka] Error parsing message:', err.message);
            }
        }
    }).catch((err: any) => {
        console.error('[Kafka] Consumer error:', err);
        rejectReady(err);
        for (const resolver of currentBatchResolvers.values()) {
            clearTimeout(resolver.timeout);
            resolver.reject(err);
        }
        currentBatchResolvers.clear();
        consumerRunning = false;
    });

    await ready;
}

async function getAdminClient(): Promise<Admin> {
    if (!admin) {
        admin = getKafkaClient().admin();
        await admin.connect();
    }
    return admin;
}

/**
 * Create the create/update topics with the configured partition counts, or verify pre-existing ones.
 *
 * Must run BEFORE the Ditto Kafka source connection subscribes: a subscribe to a missing topic
 * auto-creates it broker-side with the broker default of 1 partition (auto.create.topics.enable /
 * allow.auto.create.topics both default to true), and a create-if-missing afterwards would use it
 * silently. A pre-existing topic whose partition count differs from the config therefore fails the
 * setup instead of being used.
 *
 * @returns the partition counts actually observed on the broker (callers must use these, never the config)
 */
async function createThingsTopicsIfNotAvailable(): Promise<TopicPartitionCounts> {
    const adminClient = await getAdminClient();
    const existingTopics = await adminClient.listTopics();
    const kafkaTopicsConfig = getConfig().connections.kafka.topics.createUpdateThing;

    const requiredTopics = [
        { key: 'source' as const, topic: kafkaTopicsConfig.source.name, numPartitions: kafkaTopicsConfig.source.partitions, replicationFactor: 1 },
        { key: 'reply' as const, topic: kafkaTopicsConfig.reply.name, numPartitions: kafkaTopicsConfig.reply.partitions, replicationFactor: 1 }
    ];

    const topicsToCreate = requiredTopics.filter(topicConfig => !existingTopics.includes(topicConfig.topic));

    if (topicsToCreate.length > 0) {
        debugLog(`[Kafka] Creating ${topicsToCreate.length} topics...`);
        await adminClient.createTopics({
            topics: topicsToCreate.map(({ topic, numPartitions, replicationFactor }) => ({ topic, numPartitions, replicationFactor }))
        });

        const updatedTopics = await adminClient.listTopics();
        const missingTopics = requiredTopics.filter(topicConfig => !updatedTopics.includes(topicConfig.topic));

        if (missingTopics.length > 0) {
            throw new Error(`Topics not found after creation: ${missingTopics.map(c => c.topic).join(', ')}`);
        }
    } else {
        debugLog('[Kafka] All required topics already exist');
    }

    // Only called once every topic is known to exist: a metadata request for a missing topic would
    // itself auto-create it (kafkajs sends allowAutoTopicCreation=true).
    const metadata = await adminClient.fetchTopicMetadata({ topics: requiredTopics.map(t => t.topic) });
    const actualPartitions = new Map(metadata.topics.map(t => [t.name, t.partitions.length]));

    const counts: TopicPartitionCounts = { source: 0, reply: 0 };
    for (const topicConfig of requiredTopics) {
        const created = topicsToCreate.includes(topicConfig);
        const actual = actualPartitions.get(topicConfig.topic) ?? 0;
        if (actual !== topicConfig.numPartitions) {
            throw new Error(`Kafka topic ${topicConfig.topic} exists with ${actual} partition(s), config expects ` +
                `${topicConfig.numPartitions} - delete it or fix the config (a topic auto-created by a Ditto subscribe has 1 partition)`);
        }
        counts[topicConfig.key] = actual;
        console.log(`[Kafka] Topic ${topicConfig.topic}: ${actual} partition(s) (${created ? 'created' : 'existing, verified'})`);
    }
    return counts;
}

/**
 * Wait until the consumer group of the Ditto Kafka source has ALL `expectedPartitions` partitions of
 * `topic` assigned. Ditto reports the source "open / Consumer started." when its consumer actor
 * starts, not when Kafka has assigned partitions - and with auto.offset.reset=latest (Ditto leaves
 * the Kafka default) anything produced before the assignment is never consumed.
 *
 * Assumes the classic consumer group protocol: DescribeGroups exposes member assignments only for
 * classic groups (Ditto uses kafka-clients 3.x; a 4.x client with group.protocol=consumer would be
 * invisible here). A group that does not exist yet is reported as state "Dead" without an error and
 * is simply polled again; a member without an assignment (mid-rebalance) decodes to null.
 *
 * Residual window: once the group is Stable the Java consumer resolves its `latest` position on its
 * next poll (Pekko poll-interval 50ms). Callers spend seconds (target connection, own consumer start)
 * before producing, which covers it - never move the first produce ahead of this wait.
 */
async function waitForConsumerGroupAssigned(groupId: string, topic: string, expectedPartitions: number): Promise<void> {
    const adminClient = await getAdminClient();
    const deadline = Date.now() + GROUP_ASSIGN_TIMEOUT_MS;
    let state = 'unknown';
    let assigned: number[] = [];
    let lastError: string | undefined;

    console.log(`[Kafka] Waiting for consumer group ${groupId} to be assigned ${expectedPartitions} partition(s) of ${topic}...`);

    while (true) {
        try {
            const { groups } = await adminClient.describeGroups([groupId]);
            const group = groups.find(g => g.groupId === groupId) ?? groups[0];
            state = group?.state ?? 'unknown';
            const partitions = new Set<number>();
            for (const member of group?.members ?? []) {
                const decoded = AssignerProtocol.MemberAssignment.decode(member.memberAssignment);
                for (const partition of decoded?.assignment?.[topic] ?? []) {
                    partitions.add(partition);
                }
            }
            assigned = Array.from(partitions).sort((a, b) => a - b);
            lastError = undefined;

            if (state === 'Stable' && partitions.size >= expectedPartitions) {
                console.log(`[Kafka] Consumer group ${groupId} is Stable, assigned ${topic} partitions: [${assigned}]`);
                return;
            }
        } catch (err: any) {
            lastError = err.message ?? String(err);
        }

        if (Date.now() >= deadline) break;
        debugLog(`[Kafka] Consumer group ${groupId}: state ${state}, assigned [${assigned}]${lastError ? `, error: ${lastError}` : ''} - waiting`);
        await new Promise(resolve => setTimeout(resolve, GROUP_ASSIGN_POLL_MS));
    }

    throw new Error(`Ditto Kafka source consumer group ${groupId} not assigned to ${topic} within ${GROUP_ASSIGN_TIMEOUT_MS}ms ` +
        `(state ${state}, assigned [${assigned}], expected ${expectedPartitions} partitions` +
        `${lastError ? `, last error: ${lastError}` : ''}). Only classic consumer groups are visible via DescribeGroups.`);
}

async function deleteTopics(): Promise<void> {
    const adminClient = await getAdminClient();
    const kafkaTopicsConfig = getConfig().connections.kafka.topics.createUpdateThing;

    try {
        await adminClient.deleteTopics({
            topics: [kafkaTopicsConfig.source.name, kafkaTopicsConfig.reply.name]
        });
        debugLog('[Kafka] Topics deleted');
    } catch (err: any) {
        console.error('[Kafka] Error deleting topics:', err.message);
    }
}

/**
 * Create `thingsCount` things (with their inline policies) for run `runId` via the Ditto Kafka source,
 * batch by batch, waiting for the created-events on the reply topic.
 */
async function sendCreateThingsAndPolicies(thingsCount: number, replyPartitions: number, runId: string): Promise<void> {
    const prod = await initializeProducer();
    const cons = await initializeConsumer();

    await startConsumer(cons, replyPartitions);

    const config = getConfig();
    const batchSize = config.things.createBatchSize;

    debugLog(`[Kafka] Creating ${thingsCount} things (batch size: ${batchSize})...`);

    let batchNum = 0;
    let offset = 0;
    const startTime = Date.now();

    while (offset < thingsCount) {
        if (interrupted) {
            console.log(`[Kafka] Thing creation interrupted at ${offset}/${thingsCount}`);
            throw new Error('Thing creation interrupted by signal');
        }

        const batchEnd = Math.min(offset + batchSize, thingsCount);

        const batchThingIds: string[] = [];
        for (let i = offset; i < batchEnd; i++) {
            batchThingIds.push(getThingId(config, i, runId));
        }

        const consumePromise = registerBatchConsumer(batchNum + 1, new Set(batchThingIds));

        const messages = batchThingIds.map(thingId => ({
            key: thingId,
            value: null,
            headers: {
                [DEVICE_ID_HEADER]: thingId,
                [CREATE_THING_HEADER]: '1'
            }
        }));

        await prod.send({
            topic: config.connections.kafka.topics.createUpdateThing.source.name,
            messages: messages as any
        });

        await consumePromise;

        batchNum++;
        offset = batchEnd;
    }

    console.log(`[Kafka] All ${thingsCount} things created in ${Date.now() - startTime}ms`);
}

function registerBatchConsumer(batchId: number, thingIdsSet: Set<string>): Promise<void> {
    return new Promise((resolve, reject) => {
        const maxWaitDuration = parseDuration(getConfig().connections.kafka.topics.createUpdateThing.maxWaitDuration);
        const timeout = setTimeout(() => {
            const missing = Array.from(thingIdsSet);
            console.error(`[Kafka] Timeout for batch ${batchId} (${missing.length} things missing): ` +
                `${missing.slice(0, 10).join(', ')}${missing.length > 10 ? ', ...' : ''}`);
            currentBatchResolvers.delete(batchId);
            reject(new Error(`Timeout waiting for thing creation in batch ${batchId}`));
        }, maxWaitDuration);

        currentBatchResolvers.set(batchId, { thingIds: thingIdsSet, resolve, reject, timeout });
    });
}

async function sendModifyThing(thingId: string, updates: { featureId: string; propertyPath: string; value: any }, timeout?: number): Promise<void> {
    const prod = await initializeProducer();
    const config = getConfig();

    const messageHeaders: Record<string, any> = { 'requested-acks': [THING_PERSISTED_ACK] };
    if (timeout !== undefined) {
        messageHeaders.timeout = timeout;
    }

    const message = {
        topic: `${config.things.namespace}/${thingId.split(':')[1]}/${DITTO_COMMANDS_MODIFY_TOPIC_PATH}`,
        headers: messageHeaders,
        // Ditto Protocol paths are absolute JSON pointers into the thing, e.g. /features/<id>/properties/<path>
        path: `/features/${updates.featureId}/properties/${updates.propertyPath}`,
        value: updates.value
    };

    await prod.send({
        topic: config.connections.kafka.topics.createUpdateThing.source.name,
        messages: [{
            key: thingId,
            value: JSON.stringify(message),
            headers: {
                [DEVICE_ID_HEADER]: thingId,
                [DITTO_MESSAGE_HEADER]: '1'
            }
        }]
    });
}

/**
 * Stop producer and consumer (but keep admin connected for topic deletion)
 */
async function stopProducerAndConsumer(): Promise<void> {
    if (consumer && consumerRunning) {
        try {
            await consumer.stop();
            consumerRunning = false;
            debugLog('[Kafka] Consumer stopped');
        } catch (err: any) {
            console.error('[Kafka] Error stopping consumer:', err.message);
        }
    }

    const disconnectPromises: Promise<void>[] = [];

    if (producer) {
        disconnectPromises.push(
            producer.disconnect()
                .then(() => {
                    debugLog('[Kafka] Producer disconnected');
                    producer = undefined;
                })
                .catch((err: any) => console.error('[Kafka] Error disconnecting producer:', err.message))
        );
    }

    if (consumer) {
        disconnectPromises.push(
            consumer.disconnect()
                .then(() => {
                    debugLog('[Kafka] Consumer disconnected');
                    consumer = undefined;
                })
                .catch((err: any) => console.error('[Kafka] Error disconnecting consumer:', err.message))
        );
    }

    await Promise.all(disconnectPromises);
}

/**
 * Disconnect all Kafka clients including admin
 */
async function disconnectClients(): Promise<void> {
    await stopProducerAndConsumer();

    if (currentConsumerGroupId && admin) {
        try {
            await admin.deleteGroups([currentConsumerGroupId]);
            debugLog('[Kafka] Consumer group deleted');
            currentConsumerGroupId = null;
        } catch (err: any) {
            debugLog(`[Kafka] Could not delete consumer group: ${err.message}`);
        }
    }

    if (admin) {
        try {
            await admin.disconnect();
            debugLog('[Kafka] Admin disconnected');
            admin = undefined;
        } catch (err: any) {
            console.error('[Kafka] Error disconnecting admin:', err.message);
        }
    }
}

export {
    initializeProducer,
    initializeConsumer,
    createThingsTopicsIfNotAvailable,
    waitForConsumerGroupAssigned,
    deleteTopics,
    sendCreateThingsAndPolicies as createThingsAndPolicies,
    sendModifyThing,
    stopProducerAndConsumer,
    disconnectClients,
    setInterrupted,
    isInterrupted
};
