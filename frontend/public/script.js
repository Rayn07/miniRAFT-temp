const canvas = document.getElementById('paintCanvas');
const ctx = canvas.getContext('2d');
const status = document.getElementById('status');
const clearBtn = document.getElementById('clearBtn');
const colorBtns = document.querySelectorAll('.color-btn');
const socket = new WebSocket('ws://localhost:3000');

let isDrawing = false;
let lastX = 0;
let lastY = 0;
let currentColor = '#00ff41';

// Setup Canvas Style
ctx.lineJoin = 'round';
ctx.lineCap = 'round';
ctx.lineWidth = 3;

function setStatus(text, connected) {
    status.textContent = text;
    status.className = connected ? 'status-connected' : 'status-disconnected';
}

socket.onopen = () => setStatus('CONNECTED TO CLUSTER', true);
socket.onclose = () => setStatus('DISCONNECTED FROM GATEWAY', false);
socket.onerror = () => setStatus('NETWORK ERROR', false);

// --- TOOLBAR LOGIC ---

// Switch Colors
colorBtns.forEach(btn => {
    btn.addEventListener('click', () => {
        colorBtns.forEach(b => b.classList.remove('active'));
        btn.classList.add('active');
        currentColor = btn.getAttribute('data-color');
    });
});

// Clear Board (Distributed)
clearBtn.addEventListener('click', () => {
    const clearEvent = { type: 'clear' };
    if (socket.readyState === WebSocket.OPEN) {
        socket.send(JSON.stringify(clearEvent));
    }
});

// --- DRAWING LOGIC ---

canvas.addEventListener('mousedown', (e) => {
    isDrawing = true;
    [lastX, lastY] = [e.offsetX, e.offsetY];
});

canvas.addEventListener('mousemove', draw);
canvas.addEventListener('mouseup', () => isDrawing = false);

function draw(e) {
    if (!isDrawing) return;

    const segment = {
        type: 'line', // Distinguish between line and clear events
        x0: lastX,
        y0: lastY,
        x1: e.offsetX,
        y1: e.offsetY,
        color: currentColor
    };

    if (socket.readyState === WebSocket.OPEN) {
        socket.send(JSON.stringify(segment));
    }
    [lastX, lastY] = [e.offsetX, e.offsetY];
}

// --- COLLABORATION LOGIC ---

socket.onmessage = (event) => {
    const data = JSON.parse(event.data);
    
    // Handle different message types for consistency [cite: 152]
    if (data.type === 'clear') {
        ctx.clearRect(0, 0, canvas.width, canvas.height);
    } else {
        renderLine(data.x0, data.y0, data.x1, data.y1, data.color);
    }
};

function renderLine(x0, y0, x1, y1, color) {
    ctx.strokeStyle = color;
    ctx.beginPath();
    ctx.moveTo(x0, y0);
    ctx.lineTo(x1, y1);
    ctx.stroke();
}