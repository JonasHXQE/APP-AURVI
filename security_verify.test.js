'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');

process.env.TRIAL_HMAC_SECRET = process.env.TRIAL_HMAC_SECRET || 'test-trial-hmac-secret-0123456789abcdef';
process.env.PORTAL_SESSION_SECRET = process.env.PORTAL_SESSION_SECRET || 'test-portal-secret-0123456789abcdef';
process.env.MP_WEBHOOK_SECRET = process.env.MP_WEBHOOK_SECRET || 'test-mp-webhook-secret-0123456789';

const {
    app,
    sendShieldedHtml,
    sanitizeTelemetryPayload,
    sanitizeFirebaseKey,
    normalizeCloudSyncPolicy,
    isEmailVisibleToUser,
    verifyMercadoPagoWebhookSignature,
    normalizeTrialReviewNotice,
    verifyPortalSessionToken,
    generatePortalSessionToken,
    resetDdosStateForTests
} = require('./server');

test.beforeEach(() => {
    resetDdosStateForTests();
});

function startTestServer() {
    return new Promise((resolve) => {
        const server = http.createServer(app);
        server.listen(0, '127.0.0.1', () => {
            const addr = server.address();
            resolve({ server, baseUrl: `http://127.0.0.1:${addr.port}` });
        });
    });
}

test('sendShieldedHtml shields cleartext HTML behind nonce CSP and XOR+Base64 chunked payload', async () => {
    const headers = {};
    let sentStatus = 0;
    let sentBody = '';
    const mockRes = {
        setHeader(k, v) { headers[k.toLowerCase()] = v; },
        status(code) { sentStatus = code; return this; },
        send(body) { sentBody = String(body || ''); return this; }
    };

    const secretMarker = 'AURVI_SECRET_ADMIN_DOM_MARKER_99123';
    sendShieldedHtml(mockRes, `<!DOCTYPE html><html><body><div>${secretMarker}</div></body></html>`, 200);

    assert.equal(sentStatus, 200);
    assert.equal(headers['cache-control'], 'no-store, no-cache, must-revalidate, private');
    assert.equal(headers['x-robots-tag'], 'noindex, nofollow, noarchive');
    assert.ok(headers['content-security-policy'].includes("script-src 'self' 'nonce-"));
    assert.ok(!headers['content-security-policy'].split(';')[1].includes("'unsafe-inline'"));
    assert.equal(sentBody.includes(secretMarker), false, 'Cleartext HTML must not appear in HTTP response');
    assert.ok(sentBody.includes('Verificando entorno seguro AURVI...'));

    // Extract SEC payload and verify client-side XOR+Base64 roundtrip
    const secMatch = sentBody.match(/var SEC=(\{.*?\});/);
    assert.ok(secMatch, 'Encrypted SEC payload must be embedded');
    const secObj = JSON.parse(secMatch[1]);
    const keyBuf = Buffer.from(secObj.k, 'base64');
    const cipherBuf = Buffer.from(secObj.c.join(''), 'base64');
    const plainBuf = Buffer.alloc(cipherBuf.length);
    for (let i = 0; i < cipherBuf.length; i++) {
        plainBuf[i] = cipherBuf[i] ^ keyBuf[i % keyBuf.length];
    }
    const decoded = plainBuf.toString('utf8');
    assert.ok(decoded.includes(secretMarker), 'XOR+Base64 payload must reconstruct original HTML');
});

test('All web HTML views render shielded responses with anti-inspect headers', async () => {
    const { server, baseUrl } = await startTestServer();
    try {
        for (const path of ['/', '/server-status', '/portal', '/checkout/order_does_not_exist']) {
            const res = await fetch(`${baseUrl}${path}`);
            const html = await res.text();
            assert.equal(res.headers.get('x-frame-options'), 'DENY');
            assert.equal(res.headers.get('referrer-policy'), 'no-referrer');
            assert.ok((res.headers.get('content-security-policy') || '').includes("'nonce-"));
            assert.ok(html.includes('var SEC={'), `${path} must use shielded bootstrapper`);
            assert.equal(html.includes('onclick='), false, `${path} bootstrapper must not expose inline onclick`);
        }
    } finally {
        server.closeAllConnections?.();
        await new Promise((r) => server.close(r));
    }
});

test('Protected payment, license, trial, telemetry, email, and report endpoints fail closed without Bearer auth', async () => {
    const { server, baseUrl } = await startTestServer();
    try {
        const protectedCalls = [
            ['POST', '/api/payments/create-preference', { planId: 'plan_pro' }],
            ['POST', '/api/payments/process-checkout', { orderId: 'ord_1' }],
            ['GET', '/api/payments/check-order/ord_1'],
            ['GET', '/api/payments/order-status/ord_1'],
            ['POST', '/api/payments/sync-order', { orderId: 'ord_1' }],
            ['GET', '/api/payments/status/123456'],
            ['POST', '/api/payments/refund', { paymentId: '123456' }],
            ['POST', '/api/v1/installations/register', { installationId: 'inst-12345678', publicKeyPem: '-----BEGIN PUBLIC KEY-----\nMFkw\n-----END PUBLIC KEY-----' }],
            ['GET', '/api/v1/trials/status'],
            ['POST', '/api/v1/trials/review-notice/confirm', { requestId: 'req_1' }],
            ['POST', '/api/v1/reports', { type: 'bug', subject: 'Prueba', description: 'Descripcion suficientemente larga' }],
            ['GET', '/api/v1/reports/my'],
            ['GET', '/api/v1/emails/my'],
            ['POST', '/api/v1/emails/email_1/read', {}],
            ['POST', '/api/presence/heartbeat', {}],
            ['POST', '/api/v1/telemetry/event', { eventName: 'app_open' }]
        ];

        for (const [method, path, body] of protectedCalls) {
            const res = await fetch(`${baseUrl}${path}`, {
                method,
                headers: body ? { 'Content-Type': 'application/json' } : {},
                body: body ? JSON.stringify(body) : undefined
            });
            assert.equal(res.status, 401, `${method} ${path} should return 401 without Authorization Bearer`);
            const json = await res.json();
            assert.equal(json.success, false);
        }

        // Public version check should respond cleanly without auth
        const verRes = await fetch(`${baseUrl}/api/versions/check?appVersion=1.0.0&appVersionCode=1`);
        assert.equal(verRes.status, 200);
        const verJson = await verRes.json();
        assert.equal(verJson.success, true);
    } finally {
        server.closeAllConnections?.();
        await new Promise((r) => server.close(r));
    }
});

test('Mercado Pago webhook verifies HMAC signature when MP_WEBHOOK_SECRET is configured', async () => {
    const crypto = require('node:crypto');
    const reqInvalid = {
        headers: {},
        query: { 'data.id': '99887766' },
        body: { data: { id: '99887766' }, type: 'payment' }
    };
    const invalidRes = verifyMercadoPagoWebhookSignature(reqInvalid);
    assert.equal(invalidRes.enforced, true);
    assert.equal(invalidRes.verified, false);

    const ts = String(Math.floor(Date.now() / 1000));
    const reqId = 'req-mp-001';
    const manifest = `id:99887766;request-id:${reqId};ts:${ts};`;
    const v1 = crypto.createHmac('sha256', process.env.MP_WEBHOOK_SECRET).update(manifest).digest('hex');
    const reqValid = {
        headers: {
            'x-signature': `ts=${ts},v1=${v1}`,
            'x-request-id': reqId
        },
        query: { 'data.id': '99887766' },
        body: { data: { id: '99887766' }, type: 'payment' }
    };
    const validRes = verifyMercadoPagoWebhookSignature(reqValid);
    assert.equal(validRes.verified, true);

    const { server, baseUrl } = await startTestServer();
    try {
        const httpRes = await fetch(`${baseUrl}/api/mercadopago/webhook`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ data: { id: '99887766' }, type: 'payment' })
        });
        assert.equal(httpRes.status, 401);
    } finally {
        server.closeAllConnections?.();
        await new Promise((r) => server.close(r));
    }
});

test('sanitizeTelemetryPayload preserves allowed Android telemetry and strips XSS/forbidden keys', () => {
    const cleaned = sanitizeTelemetryPayload({
        deviceId: 'DEV-ABC-123',
        deviceModel: '<script>alert(1)</script>Pixel 8 Pro',
        manufacturer: 'Google',
        brand: 'google',
        platform: 'windows',
        osVersion: '15',
        sdkInt: 35,
        cpuArch: 'arm64-v8a',
        appVersion: '2.4.0',
        appVersionCode: 24,
        connectionType: 'cellular_5g',
        networkOperator: 'Claro',
        isMetered: true,
        isVpn: false,
        ramTotalMb: 12000,
        ramAvailableMb: 6400,
        storageFreeMb: 40960,
        storageTotalGb: 256,
        batteryLevel: 84,
        isCharging: true,
        screenResolution: '1344x2992',
        timezone: 'America/Lima',
        locale: 'es-PE',
        isRooted: false,
        isEmulator: false,
        localIntegrityStatus: 'clean',
        latitude: -12.0464,
        longitude: -77.0428,
        macAddress: '00:11:22:33:44:55'
    }, { headers: {}, ip: '190.12.1.5' });

    assert.equal(cleaned.platform, 'android');
    assert.equal(cleaned.source, 'mobile_app');
    assert.equal(cleaned.deviceModel, 'alert(1)Pixel 8 Pro');
    assert.equal(cleaned.connectionType, 'cellular_5g');
    assert.equal(cleaned.batteryLevel, 84);
    assert.equal(cleaned.latitude, undefined);
    assert.equal(cleaned.longitude, undefined);
    assert.equal(cleaned.macAddress, undefined);
    assert.ok(cleaned.ipHash);
});

test('isEmailVisibleToUser enforces strict involved-only privacy', () => {
    assert.equal(isEmailVisibleToUser({ category: 'report', targetUid: 'uid_a' }, 'uid_b', 'b@test.com'), false);
    assert.equal(isEmailVisibleToUser({ visibilityScope: 'involved_only', targetEmails: ['a@test.com'] }, 'uid_b', 'b@test.com'), false);
    assert.equal(isEmailVisibleToUser({ category: 'report', targetUid: 'uid_a' }, 'uid_a', 'a@test.com'), true);
    assert.equal(isEmailVisibleToUser({ isGlobalBroadcast: true }, 'uid_b', 'b@test.com'), true);
});

test('normalizeTrialReviewNotice & portal session tokens enforce expected contracts', () => {
    const approved = normalizeTrialReviewNotice({
        noticeId: 'notice_1',
        requestId: 'req_1',
        decision: 'approved',
        reason: 'Validación manual aprobada',
        licenseKey: 'bcvt-1234-abcd',
        expiresAt: '2026-12-10T00:00:00.000Z',
        acknowledged: false
    }, 'uid_1', 'user@example.com');
    assert.equal(approved.decision, 'APPROVED');
    assert.equal(approved.licenseKey, 'BCVT-1234-ABCD');
    assert.equal(approved.acknowledged, false);
    assert.equal(approved.confirmed, false);

    const rejected = normalizeTrialReviewNotice({
        requestId: 'req_2',
        decision: 'REJECTED',
        reason: 'Solicitud duplicada',
        licenseKey: 'BCVT-SHOULD-BE-NULL',
        expiresAt: '2026-12-10T00:00:00.000Z'
    }, 'uid_1', 'user@example.com');
    assert.equal(rejected.decision, 'REJECTED');
    assert.equal(rejected.licenseKey, null);
    assert.equal(rejected.expiresAt, null);

    const tok = generatePortalSessionToken('BCVY-1111-2222');
    assert.equal(verifyPortalSessionToken('BCVY-1111-2222', tok), true);
    assert.equal(verifyPortalSessionToken('BCVY-1111-2222', tok + 'x'), false);
});

test('Global anti-DDoS shield allows normal mixed traffic and blocks burst floods per IP across all routes', async () => {
    const { server, baseUrl } = await startTestServer();
    try {
        // 1. Normal realistic usage pattern (18 requests across HTML, version check, trials catalog, portal) succeeds cleanly
        for (let i = 0; i < 18; i++) {
            const path = i % 3 === 0 ? '/' : (i % 3 === 1 ? '/api/versions/check?appVersion=1.0.0' : '/portal');
            const res = await fetch(`${baseUrl}${path}`, {
                headers: { 'x-forwarded-for': '198.51.100.10' }
            });
            assert.equal(res.status, 200, `Normal request #${i} on ${path} must not be blocked`);
        }

        // 2. Flood from attacker IP (> 50 requests in < 10s) triggers global 429 DDoS block on any route (including unknown paths)
        let got429 = false;
        let retryHeader = null;
        for (let i = 0; i < 58; i++) {
            const res = await fetch(`${baseUrl}/probe-flood-${i}`, {
                headers: { 'x-forwarded-for': '203.0.113.77' }
            });
            if (res.status === 429) {
                got429 = true;
                retryHeader = res.headers.get('retry-after');
                break;
            }
        }
        assert.equal(got429, true, 'Excessive burst flood from attacker IP must be blocked with HTTP 429');
        assert.ok(Number(retryHeader) >= 1, 'HTTP 429 response must include Retry-After header');

        // 3. Another legitimate IP remains unaffected
        const cleanRes = await fetch(`${baseUrl}/api/versions/check?appVersion=1.0.0`, {
            headers: { 'x-forwarded-for': '198.51.100.10' }
        });
        assert.equal(cleanRes.status, 200);

        // 4. Web portal uses single-row horizontal scroll theme bar and circular Christmas brand SVG
        const portalRes = await fetch(`${baseUrl}/portal`, {
            headers: { 'x-forwarded-for': '198.51.100.11' }
        });
        const portalHtml = await portalRes.text();
        const secMatch = portalHtml.match(/var SEC=(\{.*?\});/);
        assert.ok(secMatch);
        const secObj = JSON.parse(secMatch[1]);
        const keyBuf = Buffer.from(secObj.k, 'base64');
        const cipherBuf = Buffer.from(secObj.c.join(''), 'base64');
        const plainBuf = Buffer.alloc(cipherBuf.length);
        for (let i = 0; i < cipherBuf.length; i++) {
            plainBuf[i] = cipherBuf[i] ^ keyBuf[i % keyBuf.length];
        }
        const decodedHtml = plainBuf.toString('utf8');
        assert.ok(decodedHtml.includes('flex-wrap: nowrap;'));
        assert.ok(decodedHtml.includes('overflow-x: auto;'));
        assert.ok(decodedHtml.includes('<circle class="aurvi-xmas-only"'));
        assert.ok(decodedHtml.includes('aurviAestheticShimmer'));
        assert.ok(decodedHtml.includes('aurviPetalFloat'));
        assert.ok(portalHtml.includes('SEC=null;'));
    } finally {
        server.closeAllConnections?.();
        await new Promise((r) => server.close(r));
    }
});

test('Sync policy, status, batch-sync, cloud wipe, and account deletion fail closed without Bearer auth', async () => {
    const { server, baseUrl } = await startTestServer();
    try {
        const syncCalls = [
            ['GET', '/api/v1/sync/policy', null],
            ['POST', '/api/v1/sync/status', { syncStatus: 'AL_DIA' }],
            ['POST', '/api/v1/reports/batch-sync', { reports: [] }],
            ['POST', '/api/v1/sync/wipe-cloud', { confirm: true }],
            ['DELETE', '/api/v1/account', { confirm: true }]
        ];
        for (const [method, path, body] of syncCalls) {
            const res = await fetch(`${baseUrl}${path}`, {
                method,
                headers: body ? { 'Content-Type': 'application/json' } : {},
                body: body ? JSON.stringify(body) : undefined
            });
            assert.equal(res.status, 401, `${method} ${path} must reject unauthenticated requests`);
            const json = await res.json();
            assert.equal(json.success, false);
        }

        // Probe blocking check
        const probeRes = await fetch(`${baseUrl}/.env`, {
            headers: { 'x-forwarded-for': '203.0.113.99' }
        });
        assert.equal(probeRes.status, 429);
        assert.equal(sanitizeFirebaseKey('uid.with/bad$chars#1'), 'uid_with_bad_chars_1');

        const policy = normalizeCloudSyncPolicy({ minSyncIntervalMinutes: 2, maxBatchSize: 9999, conflictStrategy: 'invalid' });
        assert.equal(policy.minSyncIntervalMinutes, 15);
        assert.equal(policy.maxBatchSize, 450);
        assert.equal(policy.conflictStrategy, 'last_write_wins');
    } finally {
        server.closeAllConnections?.();
        await new Promise((r) => server.close(r));
    }
});
