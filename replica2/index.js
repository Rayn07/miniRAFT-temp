const express = require('express');
const axios = require('axios');
const app = express();
app.use(express.json());

// --- RAFT STATE ---
let state = 'follower';
let currentTerm = 0;
let votedFor = null;
let leaderId = null;
let log = [];
let commitIndex = 0;
let electionTimeout = null;
let heartbeatInterval = null;

const REPLICA_ID = process.env.REPLICA_ID;
const PORT = process.env.PORT;
const PEERS = process.env.PEERS ? process.env.PEERS.split(',') : [];
const MAJORITY = Math.floor((PEERS.length + 1) / 2) + 1;

function clearHeartbeatInterval() {
    if (heartbeatInterval) {
        clearInterval(heartbeatInterval);
        heartbeatInterval = null;
    }
}

function becomeFollower(newTerm, newLeaderId = null) {
    if (typeof newTerm === 'number' && newTerm > currentTerm) {
        currentTerm = newTerm;
        votedFor = null;
    }
    if (newLeaderId) {
        leaderId = newLeaderId;
    }
    if (state !== 'follower') {
        console.log(`Replica ${REPLICA_ID} stepping down to FOLLOWER. Term: ${currentTerm}`);
    }
    state = 'follower';
    clearHeartbeatInterval();
    resetElectionTimeout();
}

// --- RAFT LOGIC: ELECTION ---
function resetElectionTimeout() {
    if (electionTimeout) clearTimeout(electionTimeout);
    const timeout = Math.floor(Math.random() * 300) + 500;
    electionTimeout = setTimeout(startElection, timeout);
}

async function startElection() {
    if (state === 'leader') return;

    state = 'candidate';
    currentTerm++;
    votedFor = REPLICA_ID;
    let votesReceived = 1;
    const electionTerm = currentTerm;

    console.log(`Replica ${REPLICA_ID} starting election. Term: ${currentTerm}`);

    await Promise.all(PEERS.map(async (peer) => {
        try {
            const res = await axios.post(`${peer}/request-vote`, {
                term: electionTerm,
                candidateId: REPLICA_ID
            }, { timeout: 300 });

            if (res.data.term > currentTerm) {
                becomeFollower(res.data.term);
                return;
            }

            if (state === 'candidate' && currentTerm === electionTerm && res.data.voteGranted) {
                votesReceived++;
            }
        } catch (e) {
            // Ignore peer failures during election and rely on quorum.
        }
    }));

    if (state === 'candidate' && currentTerm === electionTerm && votesReceived >= MAJORITY) {
        becomeLeader();
    } else {
        resetElectionTimeout();
    }
}

function becomeLeader() {
    state = 'leader';
    leaderId = REPLICA_ID;
    clearHeartbeatInterval();
    console.log(`Replica ${REPLICA_ID} became LEADER for term ${currentTerm}`);
    heartbeatInterval = setInterval(sendHeartbeats, 150);
    sendHeartbeats();
}

function sendHeartbeats() {
    if (state !== 'leader') return;

    PEERS.forEach((peer) => {
        axios.post(`${peer}/heartbeat`, {
            term: currentTerm,
            leaderId: REPLICA_ID,
            leaderCommit: commitIndex
        }).catch(() => {});
    });
}

async function replicateAndCommit(stroke) {
    const entry = { term: currentTerm, stroke };
    const prevLogIndex = log.length - 1;
    const entryIndex = log.length;
    log.push(entry);

    let acknowledgements = 1;

    await Promise.all(PEERS.map(async (peer) => {
        try {
            const appendRes = await axios.post(`${peer}/append-entries`, {
                term: currentTerm,
                leaderId: REPLICA_ID,
                prevLogIndex,
                entry,
                leaderCommit: commitIndex
            }, { timeout: 450 });

            if (appendRes.data.term > currentTerm) {
                becomeFollower(appendRes.data.term);
                return;
            }

            if (appendRes.data.success) {
                acknowledgements++;
                return;
            }

            if (typeof appendRes.data.logLength === 'number') {
                const fromIndex = Math.max(0, appendRes.data.logLength);
                const syncRes = await axios.post(`${peer}/sync-log`, {
                    term: currentTerm,
                    leaderId: REPLICA_ID,
                    fromIndex,
                    entries: log.slice(fromIndex),
                    leaderCommit: commitIndex
                }, { timeout: 600 });

                if (syncRes.data.success) {
                    acknowledgements++;
                }
            }
        } catch (e) {
            // Ignore unreachable peers and continue with quorum.
        }
    }));

    if (state !== 'leader') {
        return { success: false, error: 'Lost leadership during replication' };
    }

    if (acknowledgements >= MAJORITY) {
        commitIndex = entryIndex + 1;
        sendHeartbeats();
        console.log(`Replica ${REPLICA_ID} committed entry ${entryIndex}. Term: ${currentTerm}`);
        return { success: true, committedEntry: stroke, term: currentTerm, commitIndex };
    }

    log.pop();
    return { success: false, error: 'Failed to reach majority quorum' };
}

function handleLeaderAppend(term, incomingLeaderId, prevLogIndex, entry, leaderCommit) {
    if (term < currentTerm) {
        return { success: false, term: currentTerm };
    }

    if (term > currentTerm || state !== 'follower') {
        becomeFollower(term, incomingLeaderId);
    } else {
        leaderId = incomingLeaderId;
        resetElectionTimeout();
    }

    if (typeof prevLogIndex === 'number' && prevLogIndex >= 0 && prevLogIndex >= log.length) {
        return { success: false, term: currentTerm, logLength: log.length };
    }

    if (entry) {
        if (typeof prevLogIndex === 'number' && prevLogIndex + 1 < log.length) {
            log = log.slice(0, prevLogIndex + 1);
        }
        log.push(entry);
    }

    if (typeof leaderCommit === 'number') {
        commitIndex = Math.min(leaderCommit, log.length);
    }

    return { success: true, term: currentTerm, logLength: log.length, commitIndex };
}

// --- RPC ENDPOINTS ---
app.post('/request-vote', (req, res) => {
    const { term, candidateId } = req.body;

    if (term < currentTerm) {
        return res.send({ voteGranted: false, term: currentTerm });
    }

    if (term > currentTerm) {
        becomeFollower(term);
    }

    if (term === currentTerm && (votedFor === null || votedFor === candidateId)) {
        votedFor = candidateId;
        resetElectionTimeout();
        return res.send({ voteGranted: true, term: currentTerm });
    }

    res.send({ voteGranted: false, term: currentTerm });
});

app.post('/client-stroke', async (req, res) => {
    const { stroke } = req.body;

    if (state !== 'leader') {
        return res.status(409).send({
            success: false,
            message: 'Not leader',
            term: currentTerm,
            leaderId
        });
    }

    if (!stroke || typeof stroke !== 'object') {
        return res.status(400).send({ success: false, message: 'Invalid stroke payload' });
    }

    const result = await replicateAndCommit(stroke);

    if (!result.success) {
        return res.status(503).send(result);
    }

    res.send(result);
});

app.post('/append-entries', (req, res) => {
    const { term, leaderId: incomingLeaderId, entry = null, prevLogIndex = null, leaderCommit = null } = req.body;
    res.send(handleLeaderAppend(term, incomingLeaderId, prevLogIndex, entry, leaderCommit));
});

app.post('/heartbeat', (req, res) => {
    const { term, leaderId: incomingLeaderId, leaderCommit = null } = req.body;
    res.send(handleLeaderAppend(term, incomingLeaderId, null, null, leaderCommit));
});

app.get('/sync-log', (req, res) => {
    const fromIndex = parseInt(req.query.index) || 0;
    res.send({
        entries: log.slice(fromIndex),
        commitIndex,
        term: currentTerm
    });
});

app.post('/sync-log', (req, res) => {
    const { term, leaderId: incomingLeaderId, fromIndex = log.length, entries = [], leaderCommit = null } = req.body;

    if (term < currentTerm) {
        return res.send({ success: false, term: currentTerm });
    }

    if (term > currentTerm || state !== 'follower') {
        becomeFollower(term, incomingLeaderId);
    } else {
        leaderId = incomingLeaderId;
        resetElectionTimeout();
    }

    const start = Math.max(0, Number(fromIndex) || 0);
    if (start < log.length) {
        log = log.slice(0, start);
    }
    if (Array.isArray(entries) && entries.length > 0) {
        log.push(...entries);
    }

    if (typeof leaderCommit === 'number') {
        commitIndex = Math.min(leaderCommit, log.length);
    }

    res.send({ success: true, logLength: log.length, commitIndex, term: currentTerm });
});

app.get('/status', (req, res) => {
    res.send({
        id: REPLICA_ID,
        state,
        term: currentTerm,
        leaderId,
        logLength: log.length,
        commitIndex
    });
});

app.listen(PORT, () => {
    console.log(`Replica ${REPLICA_ID} online on port ${PORT}.`);
    resetElectionTimeout();
});