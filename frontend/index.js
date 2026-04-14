const express = require('express');
const path = require('path');
const app = express();
const PORT = 8080;


app.use(express.static(path.join(__dirname, 'public')));

app.get('/health', (_req, res) => {
    res.send({ ok: true });
});

app.listen(PORT, () => {
    console.log(`Frontend UI available at http://localhost:${PORT}`);
});