// 只在非生产环境的 script-runner 子进程中运行。大端序，帧格式见设备 SDK 设计第 6.6 节。
function check(ok) {
    if (!ok) throw new Error("raw4: 帧格式错误");
}

function work(n) {
    check(Number.isInteger(n) && n >= 0 && n <= 0xffffffff);
    // 最高位为 1 时，其余各位是占用的微秒数，按时钟计时，不受 CPU 快慢影响。
    if (n >= 0x80000000) {
        var end = Date.now() + (n - 0x80000000) / 1000;
        while (Date.now() < end) {}
        return 0;
    }
    var sum = 0;
    for (var i = 0; i < n; i++) sum = (sum + i) | 0;
    return sum;
}

// 隔离验证负载。普通报文不经过该入口。
function exercise(fault) {
    switch (fault) {
        case 1: for (;;) {}
        case 2: {
            var buffers = [];
            for (;;) buffers.push(new Uint8Array(1024 * 1024).fill(1));
        }
        case 4: new Array(4294967295).forEach(function () {}); break;
        case 5: /^(a+)+(?=b)$/.test("a".repeat(64) + "!"); break;
    }
    throw new Error("raw4: 隔离验证");
}

function rawDataToProtocol(bytes) {
    var view = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
    var pos = 0;
    function u8() { return view.getUint8(pos++); }
    function u64() {
        var number = view.getUint32(pos) * 4294967296 + view.getUint32(pos + 4);
        pos += 8;
        check(Number.isSafeInteger(number));
        return number;
    }
    function properties() {
        var p = {seq: u64()};
        var mask = u8();
        check(mask <= 7);
        for (var i = 0; i < 3; i++) {
            if (mask & (1 << i)) {
                var value = view.getFloat64(pos);
                check(Number.isFinite(value));
                p["v" + (i + 1)] = value;
                pos += 8;
            }
        }
        return p;
    }
    check(u8() === 1);
    var type = u8(), ack = u8(), n = u8(), id = "";
    check(ack <= 1 && n >= 1 && n <= 64);
    for (var i = 0; i < n; i++) id += String.fromCharCode(u8());
    check(/^[A-Za-z0-9_-]+$/.test(id));
    var ts = u64();
    var message = {id: id, version: "1.0", ts: ts, sys: {ack: ack}};
    var pad = false;
    if (type === 126) {
        var fault = u8();
        if (fault !== 3) exercise(fault);
        work(view.getUint32(pos));
        pos += 4;
        type = 1;
        pad = true;
    }
    if (type === 1) {
        message.method = "thing.property.post";
        message.params = properties();
    } else if (type === 2) {
        message.method = "thing.event.sample.post";
        message.params = {time: ts, value: {n: u64()}};
    } else if (type === 3) {
        message.method = "thing.batch.post";
        var props = {}, events = [], groups = u8();
        for (var g = 0; g < groups; g++) {
            var time = u64(), p = properties();
            for (var key of Object.keys(p)) {
                if (!props[key]) props[key] = [];
                props[key].push({time: time, value: p[key]});
            }
        }
        var count = u8();
        for (var e = 0; e < count; e++) events.push({time: u64(), value: {n: u64()}});
        check(count + groups > 0);
        message.params = {properties: props, events: count ? {sample: events} : {}};
    } else if (type === 5) {
        check(ts === 0 && ack === 0);
        var method = u8(), service = u8(), code = u8() * 256 + u8();
        var sid = ["", "echo", "slow", "count"][service];
        check((method === 3 && sid) || ((method === 1 || method === 2) && service === 0));
        var json = "";
        while (pos < bytes.length) json += String.fromCharCode(u8());
        message = {
            id: id, code: code, data: JSON.parse(json),
            method: method === 3 ? "thing.service." + sid : method === 1 ? "thing.property.set" : "thing.property.get"
        };
    } else {
        throw new Error("raw4: 消息类型错误");
    }
    check(pad || pos === bytes.length);
    return message;
}

function protocolToRawData(json) {
    var id = json.id, response = typeof json.code === "number";
    check(typeof id === "string" && /^[A-Za-z0-9_-]{1,64}$/.test(id));
    var bytes = [1, response ? 6 : 4, response ? 0 : 1, id.length];
    for (var i = 0; i < id.length; i++) bytes.push(id.charCodeAt(i));
    for (var j = 0; j < 8; j++) bytes.push(0);
    if (response) {
        var suffix = /_([0-9a-z]+)$/.exec(id);
        if (suffix) work(parseInt(suffix[1], 36));
        check(Number.isInteger(json.code) && json.code >= 0 && json.code <= 65535);
        bytes.push(json.code >> 8, json.code & 255);
    } else {
        switch (json.method) {
            case "thing.property.set": bytes.push(1, 0); break;
            case "thing.property.get": bytes.push(2, 0); break;
            case "thing.service.echo": bytes.push(3, 1); break;
            case "thing.service.slow": bytes.push(3, 2); break;
            case "thing.service.count": bytes.push(3, 3); break;
            default: throw new Error("raw4: 下发类型错误");
        }
        // 物模型参数只有数字与 ASCII 标识符。
        var params = JSON.stringify(json.params || {});
        for (var k = 0; k < params.length; k++) {
            check(params.charCodeAt(k) < 128);
            bytes.push(params.charCodeAt(k));
        }
    }
    return bytes;
}
