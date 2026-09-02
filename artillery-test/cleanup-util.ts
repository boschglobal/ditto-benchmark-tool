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
import { getThingId, RUN_ID_MARKER } from './config';

/**
 * Log manual cleanup instructions when automated cleanup fails
 */
export function logManualCleanupInstructions(
    thingsDeleted: boolean, connectionsDeleted: boolean,
    thingsCount: number, runId: string | null,
    kafkaSourceConnectionId: string | null,
    kafkaTargetConnectionId: string | null,
    httpPushConnectionIds: string[]): void {


    if (thingsDeleted && connectionsDeleted) {
        return;
    }

    const config = getConfig();
    const yamlLines: string[] = [];
    const envLines: string[] = [];

    // Cleanup mode
    yamlLines.push('cleanupOnly: true');
    envLines.push('CLEANUP_ONLY=1');

    if (!thingsDeleted) {
        yamlLines.push('things.createBeforeTest: false');
        yamlLines.push('things.deleteAfterTest: true');
        envLines.push('CREATE_THINGS=0');
        envLines.push('DELETE_THINGS=1');
    }

    if (!connectionsDeleted) {
        yamlLines.push('connections.createBeforeTest: false');
        yamlLines.push('connections.deleteAfterTest: true');
        envLines.push('CREATE_DITTO_CONNECTIONS=0');
        envLines.push('DELETE_DITTO_CONNECTIONS=1');

        if (kafkaSourceConnectionId) {
            yamlLines.push(`connections.preCreatedIds.kafkaSource: "${kafkaSourceConnectionId}"`);
            envLines.push(`KAFKA_SOURCE_CONNECTION_ID="${kafkaSourceConnectionId}"`);
        }
        if (kafkaTargetConnectionId) {
            yamlLines.push(`connections.preCreatedIds.kafkaTarget: "${kafkaTargetConnectionId}"`);
            envLines.push(`KAFKA_TARGET_CONNECTION_ID="${kafkaTargetConnectionId}"`);
        }
        if (httpPushConnectionIds.length > 0) {
            // preCreatedIds carries a single id; extra split connections must be deleted directly.
            yamlLines.push(`connections.preCreatedIds.httpPush: "${httpPushConnectionIds[0]}"`);
            envLines.push(`HTTP_PUSH_CONNECTION_ID="${httpPushConnectionIds[0]}"`);
            httpPushConnectionIds.slice(1).forEach(id => {
                yamlLines.push(`# additional HTTP Push connection to delete via the connections API: ${id}`);
            });
        }
    }

    console.error('');
    console.error('========================================================');
    console.error('  MANUAL CLEANUP REQUIRED');
    console.error('========================================================');

    if (!thingsDeleted) {
        if (runId) {
            console.error(`# Things of this run to delete: ${thingsCount} (run id ${runId})`);
            console.error(`#   Range: ${getThingId(config, 0, runId)} to ${getThingId(config, thingsCount - 1, runId)}`);
            envLines.push(`THINGS_RUN_ID=${runId}`);
        }
        console.error(`# Cleanup-only mode sweeps EVERY thing of this tool (any run: ids matching *-${RUN_ID_MARKER}-*)`);
        console.error('# and its policy; a policy whose thing was never created is found only via the run\'s ids.');
    }

    console.error('');
    console.error('# ---- config.yml values (copy-paste) ----');
    yamlLines.forEach(line => console.error(line));

    console.error('');
    console.error('# ---- Environment variables (copy-paste) ----');
    envLines.forEach(line => console.error(`export ${line}`));

    console.error('');
    console.error('# Then re-run the test to perform cleanup.');
    console.error('========================================================');
    console.error('');
}
