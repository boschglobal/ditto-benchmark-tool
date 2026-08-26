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

import { getConfig } from './common';
import * as httpUtil from './http-util';
import * as kafkaUtil from './kafka-util';
import { logManualCleanupInstructions } from './cleanup-util';
import { DEVICE_LIVE_MESSAGES, getConfigEnabledScenarios, getThingId, MODIFY_THINGS, TestConfig } from './config';
import { debugLog } from './utils';
import { WebSocketChannel } from './channels/websocket-channel';

interface DeleteCounts {
    deleted: number;
    notFound: number;
    failed: number;
}

interface DeleteThingsResult {
    ok: boolean;
    things: DeleteCounts;
    policies: DeleteCounts;
}

/**
 * TestSetup - Manages resource lifecycle for Artillery tests
 * Handles: connections, things creation/deletion, Kafka topics, cleanup
 */
export class TestSetup {
    readonly config: TestConfig = getConfig();
    httpPushConnectionId: string | null = null;
    kafkaSourceConnectionId: string | null = null;
    kafkaTargetConnectionId: string | null = null;
    httpPushConnectionCreated: boolean = false;
    kafkaSourceConnectionCreated: boolean = false;
    kafkaTargetConnectionCreated: boolean = false;
    cleanupCalled: boolean = false;
    cleanupSucceeded: boolean = false;
    public cleanupOnly: boolean = false;

    createThingsInitiated = false;
    thingsDeleted = false;
    connectionsDeleted = false;
    /** Partition counts observed when the Kafka topics were created/verified in setupConnections(). */
    topicPartitions: kafkaUtil.TopicPartitionCounts | null = null;

    readonly shouldDeleteThings = this.config.things.deleteAfterTest && this.config.things.count > 0;
    readonly shouldDeleteConnections = this.config.connections.deleteAfterTest;

    public constructor(cleanupOnly: boolean = false) {
        this.cleanupOnly = cleanupOnly;
        if (cleanupOnly) {
            this.httpPushConnectionId = this.config.connections.preCreatedIds.httpPush || null;
            this.httpPushConnectionCreated = true;
            this.kafkaSourceConnectionId = this.config.connections.preCreatedIds.kafkaSource || null;
            this.kafkaSourceConnectionCreated = true;
            this.kafkaTargetConnectionId = this.config.connections.preCreatedIds.kafkaTarget || null;
            this.kafkaTargetConnectionCreated = true;
        }
    }

    /**
     * Setup Ditto connections
     */
    async setupConnections() {
        console.log('\n[Setup] Configuring Ditto connections...');

        const enabledScenarios = getConfigEnabledScenarios(this.config);
        const scenarioNames = enabledScenarios.map(s => s.name);
        console.log(`[Setup] Scenarios to set up: ${scenarioNames}`);
        const needsHttpPush = scenarioNames.includes(DEVICE_LIVE_MESSAGES) || scenarioNames.includes(MODIFY_THINGS);
        const needsKafkaSource = scenarioNames.includes(MODIFY_THINGS) || this.config.things.createBeforeTest;

        if (needsHttpPush && !this.httpPushConnectionId) {
            if (this.config.connections.preCreatedIds.httpPush) {
                console.log(`[Ditto] Using existing HTTP Push connection: ${this.config.connections.preCreatedIds.httpPush}`);
                this.httpPushConnectionId = this.config.connections.preCreatedIds.httpPush;
            } else {
                const httpConn = await httpUtil.createHttpPushConnection();
                this.httpPushConnectionId = httpConn.id;
                this.httpPushConnectionCreated = true;
            }

            if (this.httpPushConnectionId) {
                await httpUtil.waitForConnectionToOpen(this.httpPushConnectionId);
            }
        }

        if (needsKafkaSource && !this.kafkaSourceConnectionId) {
            // The topics must exist with the configured partition count BEFORE Ditto subscribes to them:
            // a subscribe to a missing topic auto-creates it broker-side with 1 partition.
            this.topicPartitions = await kafkaUtil.createThingsTopicsIfNotAvailable();

            const preCreated = this.config.connections.preCreatedIds.kafkaSource;
            if (preCreated) {
                console.log(`[Ditto] Using existing Kafka Source connection: ${preCreated}`);
                this.kafkaSourceConnectionId = preCreated;
            } else {
                const kafkaConn = await httpUtil.createKafkaSourceConnection();
                this.kafkaSourceConnectionId = kafkaConn.id;
                this.kafkaSourceConnectionCreated = true;
            }

            if (this.kafkaSourceConnectionId) {
                await httpUtil.waitForConnectionToOpen(this.kafkaSourceConnectionId);

                if (preCreated) {
                    console.warn('[Ditto] Pre-created Kafka Source connection: skipping the consumer-group wait - ' +
                        'an already running consumer re-discovers a re-created topic only after metadata.max.age.ms ' +
                        '(180s in Ditto), so the first batch may time out.');
                } else {
                    // "OPEN" only means Ditto's consumer actor started; wait until Kafka actually assigned the
                    // source partitions to it. The group id defaults to the connection id (the tool never
                    // sets specificConfig.groupId).
                    await kafkaUtil.waitForConsumerGroupAssigned(
                        this.kafkaSourceConnectionId,
                        this.config.connections.kafka.topics.createUpdateThing.source.name,
                        this.topicPartitions.source
                    );
                }
            }
        }

        console.log('[Setup] Connections configured');
    }

    /**
     * Create things via Kafka
     */
    async createThings() {
        if (!this.config.things.createBeforeTest) {
            console.log('[Setup] Thing creation disabled');
            return;
        }

        console.log('\n[Setup] Creating things...');

        if (!this.topicPartitions) {
            throw new Error('[Setup] setupConnections() must run before createThings() (Kafka topics are created there)');
        }

        if (this.config.connections.preCreatedIds.kafkaTarget) {
            console.log(`[Ditto] Using existing Kafka Target connection: ${this.config.connections.preCreatedIds.kafkaTarget}`);
            this.kafkaTargetConnectionId = this.config.connections.preCreatedIds.kafkaTarget;
            await httpUtil.waitForConnectionToOpen(this.kafkaTargetConnectionId);
        } else {
            const kafkaTargetConn = await httpUtil.createKafkaTargetConnection();
            this.kafkaTargetConnectionId = kafkaTargetConn.id;
            this.kafkaTargetConnectionCreated = true;
            if (this.kafkaTargetConnectionId) {
                await httpUtil.waitForConnectionToOpen(this.kafkaTargetConnectionId);
            }
        }

        await kafkaUtil.initializeProducer();
        await kafkaUtil.initializeConsumer();

        this.createThingsInitiated = true;
        await kafkaUtil.createThingsAndPolicies(this.config.things.count, this.topicPartitions.reply);

        console.log(`[Setup] Created ${this.config.things.count} things`);
    }

    /**
     * Delete every test thing and its (inline-created, same id) policy.
     *
     * Never throws and never stops early: this is also what the cleanup-only mode runs before a
     * benchmark, so it must get through all ids on a dirty database. 404 is a normal outcome
     * (clean database, or a thing that was never created). The policy is deleted only once the
     * thing is gone (deleted or 404): Ditto allows deleting a policy that a thing still references,
     * after which that thing is inaccessible for good. A policy skipped because its thing delete
     * failed is exactly the orphan the next cleanup pass self-heals (thing 404 -> policy deleted).
     */
    private async deleteThings(): Promise<DeleteThingsResult> {
        const things: DeleteCounts = { deleted: 0, notFound: 0, failed: 0 };
        const policies: DeleteCounts = { deleted: 0, notFound: 0, failed: 0 };

        if (!this.shouldDeleteThings) {
            return { ok: true, things, policies };
        }

        console.log(`[Cleanup] Deleting ${this.config.things.count} things and their policies...`);

        for (let i = 0; i < this.config.things.count; i++) {
            const thingId = getThingId(this.config, i);
            const thingGone = await this.deleteEntity('thing', thingId, () => httpUtil.deleteThing(thingId), things);
            if (thingGone) {
                await this.deleteEntity('policy', thingId, () => httpUtil.deletePolicy(thingId), policies);
            }
        }

        const format = (c: DeleteCounts) => `${c.deleted} deleted, ${c.notFound} not found, ${c.failed} failed`;
        console.log(`[Cleanup] Things: ${format(things)}; Policies: ${format(policies)}`);
        return { ok: things.failed === 0 && policies.failed === 0, things, policies };
    }

    /**
     * @returns true when the entity is gone afterwards (deleted, or it did not exist)
     */
    private async deleteEntity(kind: string, id: string, deleteFn: () => Promise<any>, counts: DeleteCounts): Promise<boolean> {
        try {
            await deleteFn();
            counts.deleted++;
            return true;
        } catch (err: any) {
            if (err._status === 404) {
                counts.notFound++;
                debugLog(`[Cleanup] ${kind} ${id} not found`);
                return true;
            }
            counts.failed++;
            console.error(`[Cleanup] Failed to delete ${kind} ${id}:`, err._value?.message ?? err.message ?? err);
            return false;
        }
    }

    private async deleteConnections(ignoreNotFound?: boolean): Promise<boolean> {
        if (!this.shouldDeleteConnections) {
            return true;
        }

        console.log('[Cleanup] Deleting connections...');

        try {
            if (this.httpPushConnectionId && this.httpPushConnectionCreated) {
                await httpUtil.deleteConnection(this.httpPushConnectionId);
                console.log('[Cleanup] HTTP Push connection deleted');
            }

            if (this.kafkaSourceConnectionId && this.kafkaSourceConnectionCreated) {
                await httpUtil.deleteConnection(this.kafkaSourceConnectionId);
                console.log('[Cleanup] Kafka Source connection deleted');
            }

            if (this.kafkaTargetConnectionId && this.kafkaTargetConnectionCreated) {
                await httpUtil.deleteConnection(this.kafkaTargetConnectionId);
                console.log('[Cleanup] Kafka Target connection deleted');
            }

            return true;
        } catch (err: any) {
            console.error('[Cleanup] Failed to delete connections:', err);
            if (ignoreNotFound && err._status === 404) {
                return true;
            }
            throw err;
        }
    }

    private async deleteKafkaTopics() {
        if (!this.config.connections.kafka.topics.createUpdateThing.deleteAfterTest) {
            return;
        }

        console.log('[Cleanup] Deleting Kafka topics...');
        try {
            await kafkaUtil.deleteTopics();
            console.log('[Cleanup] Kafka topics deleted');
        } catch (err: any) {
            console.error('[Cleanup] Error deleting Kafka topics:', err.message);
            throw err;
        }
    }

    /**
     * Perform complete cleanup (runs only once)
     *
     * @returns true when everything was cleaned up, false when something failed (details were logged)
     */
    async cleanup(alreadyLoggedCleanupInfo: boolean = false): Promise<boolean> {
        if (this.cleanupCalled) {
            return this.cleanupSucceeded;
        }
        this.cleanupCalled = true;

        this.thingsDeleted = false;
        this.connectionsDeleted = false;

        WebSocketChannel.resetInstance();

        try {
            // Stop producer/consumer first to prevent receiving further messages from ditto
            await kafkaUtil.stopProducerAndConsumer();
            let thingsResult: DeleteThingsResult | null = null;
            if (this.createThingsInitiated || this.cleanupOnly) {
                thingsResult = await this.deleteThings();
                this.thingsDeleted = thingsResult.ok;
            }
            // Connections and topics are cleaned up even when some things/policies could not be deleted.
            this.connectionsDeleted = await this.deleteConnections(this.cleanupOnly);
            await this.deleteKafkaTopics();
            await kafkaUtil.disconnectClients();
            if (thingsResult && !thingsResult.ok) {
                throw new Error(`Failed to delete ${thingsResult.things.failed} thing(s) / ` +
                    `${thingsResult.policies.failed} polic${thingsResult.policies.failed === 1 ? 'y' : 'ies'}`);
            }
            console.log('=== CLEANUP COMPLETE ===');
            this.cleanupSucceeded = true;
        } catch (error: any) {
            // Ditto error messages are included in the _value field.
            console.error('[Cleanup] Cleanup was interrupted or failed:', error);
            if (!alreadyLoggedCleanupInfo) {
                console.error('');
                logManualCleanupInstructions(
                    this.thingsDeleted, this.connectionsDeleted,
                    this.config.things.count,
                    this.kafkaSourceConnectionCreated ? this.kafkaSourceConnectionId : null,
                    this.kafkaTargetConnectionCreated ? this.kafkaTargetConnectionId : null,
                    this.httpPushConnectionCreated ? this.httpPushConnectionId : null
                );
            }
        }
        return this.cleanupSucceeded;
    }

    onCleanupInterrupted(alreadyLoggedCleanupInfo: boolean = false) {
        if (!alreadyLoggedCleanupInfo) {
            console.error('');
            logManualCleanupInstructions(
                this.thingsDeleted || !this.shouldDeleteThings, 
                this.connectionsDeleted || !this.shouldDeleteConnections,
                this.config.things.count,
                this.kafkaSourceConnectionCreated ? this.kafkaSourceConnectionId : null,
                this.kafkaTargetConnectionCreated ? this.kafkaTargetConnectionId : null,
                this.httpPushConnectionCreated ? this.httpPushConnectionId : null
            );
        }
    }
}
