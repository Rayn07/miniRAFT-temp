const express = require('express');
const { Server } = require('ws');
const axios = require('axios');

const app = express();
const PORT = process.env.PORT || 3000;
const REPLICAS = (process.env.REPLICAS || '').split(',').filter(Boolean);

app.get('/health', (_req, res) => {
    res.send({ ok: true, leader: currentLeader });
});

let currentLeader = null;
const committedStrokes = [];

const server = app.listen(PORT, () => console.log(`Gateway on port ${PORT}`));
const wss = new Server({ server });

function broadcast(message) {
    const payload = JSON.stringify(message);
    wss.clients.forEach((client) => {
        if (client.readyState === 1) {
            client.send(payload);
        }
    });
}

async function getReplicaStatus(replicaUrl) {
    const res = await axios.get(`${replicaUrl}/status`, { timeout: 400 });
    return { url: replicaUrl, ...res.data };
}

async function findLeader() {
    const checks = await Promise.allSettled(REPLICAS.map((replica) => getReplicaStatus(replica)));
    const statuses = checks
        .filter((result) => result.status === 'fulfilled')
        .map((result) => result.value);

    const explicitLeader = statuses
        .filter((status) => status.state === 'leader')
        .sort((a, b) => b.term - a.term)[0];

    if (explicitLeader) {
        currentLeader = explicitLeader.url;
        return currentLeader;
    }

    const followerHint = statuses
        .filter((status) => status.leaderId)
        .sort((a, b) => b.term - a.term)[0];

    if (followerHint && followerHint.leaderId) {
        const hinted = REPLICAS.find((replica) => replica.includes(`replica${followerHint.leaderId}:`));
        if (hinted) {
            currentLeader = hinted;
            return currentLeader;
        }
    }

    currentLeader = null;
    return null;
}

async function ensureLeader() {
    if (currentLeader) {
        try {
            const status = await getReplicaStatus(currentLeader);
            if (status.state === 'leader') {
                return currentLeader;
            }
        } catch (e) {
            // Fall through to active re-discovery.
        }
    }

    return findLeader();
}

async function forwardStrokeForCommit(stroke) {
    const leader = await ensureLeader();
    if (!leader) {
        throw new Error('No leader available');
    }

    try {
        const res = await axios.post(`${leader}/client-stroke`, { stroke }, { timeout: 1000 });
        return res.data;
    } catch (err) {
        await findLeader();
        if (!currentLeader || currentLeader === leader) {
            throw err;
        }

        const retry = await axios.post(`${currentLeader}/client-stroke`, { stroke }, { timeout: 1000 });
        return retry.data;
    }
}

function applyCommittedStroke(stroke) {
    committedStrokes.push(stroke);
    broadcast(stroke);
}

function sendReplay(ws) {
    committedStrokes.forEach((stroke) => {
        if (ws.readyState === 1) {
            ws.send(JSON.stringify(stroke));
        }
    });
}

wss.on('connection', (ws) => {
    sendReplay(ws);

    ws.on('message', async (message) => {
        try {
            const stroke = JSON.parse(message);
            const result = await forwardStrokeForCommit(stroke);

            if (result.success) {
                applyCommittedStroke(result.committedEntry);
            }
        } catch (e) {
            await findLeader();
        }
    });
});

setInterval(findLeader, 500);
findLeader();