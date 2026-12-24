#!/usr/bin/env python3

# -----------------------------------------------------------------------------------------------------------------------------------------
# smarthqtomqtt: SmartHQ appliances (Fisher & Paykel DishDrawers, ...: GE Appliances' and Haier's cloud) to MQTT.
#
# The appliances come from SmartHQ's cloud through gehomesdk - the library the ha_gehome Home Assistant integration is built on,
# which talks SmartHQ's own (app) API: GE's public developer API doesn't carry Fisher & Paykel appliances yet. A websocket keeps
# each appliance's values live: every change is pushed. --login once (the account's email and password, and the emailed code if
# SmartHQ asks for one); the refresh token it gets is kept in the token file (root only), the password never.
#
#   <topic>/devices/<name>   retained, each appliance: {"serial","name","model","brand","type","available","error",
#                            "drawers":{"lower":{"cycle","door","remaining","program","options","remote","reminders"},"upper":{...}},
#                            "cycles","values":{...},"ts"}  (<name>: the configured name for its serial, else the serial;
#                            a single drawer - drawers.<SERIAL>=1 - is "drawers":{"drawer":{...}}) - at start, on a change, each refresh
#   <topic>/events           {"type":"door|cycle|remote|reminder|error|available","device","drawer",...,"was"} as they happen;
#                            {"type":"request","ok",...} each request's outcome
#   <topic>/status           retained: online (connected to SmartHQ) / offline
#                            - and afresh each refresh, its beat: a status said once, at the connection, is gone from a few days' archive
#   <topic>/request          {"device":<name|serial>,"drawer":"lower|upper","action":"start|pause|cancel"} ("drawer" only for a double)
#
# Remote start is the drawer's own: its remote button, pressed with the drawer closed, enables it ("remote":true) for the
# program chosen on it; opening the drawer cancels that. A start is refused here unless the drawer has it enabled.
#
# SmartHQ pushes only changes, so an idle appliance says nothing: every refresh seconds, on the clock (UTC: 00:00, 06:00, 12:00, 18:00), each
# appliance's full state is asked of SmartHQ afresh, and published when it comes, changed or not.
#
# Settings: a key=value config file (--config <file>, default smarthqtomqtt.cfg), each also a --key value flag:
#   mqtt-server=mqtt://localhost mqtt-client=smarthqtomqtt mqtt-topic=smarthq state-dir=/var/lib/smarthqtomqtt region=EU
#   refresh=21600 program.<n>=<name> (a Fisher & Paykel program's name, by its number: below) name.<SERIAL>=<name> (each appliance's topic name) drawers.<SERIAL>=1 (a single drawer: SmartHQ calls every DishDrawer a
#   double, and its upper drawer's values are there either way) debug=false
# -----------------------------------------------------------------------------------------------------------------------------------------

import asyncio
import gc
import getpass
import json
import logging
import os
import re
import secrets
import signal
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
import aiomqtt
from gehomesdk import (
    EVENT_APPLIANCE_AVAILABLE,
    EVENT_APPLIANCE_INITIAL_UPDATE,
    EVENT_APPLIANCE_STATE_CHANGE,
    EVENT_APPLIANCE_UNAVAILABLE,
    EVENT_APPLIANCE_UPDATE_RECEIVED,
    EVENT_CONNECTED,
    EVENT_DISCONNECTED,
    ErdCode,
    ErdRemoteCommand,
    GeWebsocketClient,
)
from gehomesdk.clients.smart_hq_login import GeSmartHqLogin

CONFIG_FILE_DEFAULT = "smarthqtomqtt.cfg"
RECONNECT_MIN, RECONNECT_MAX = 15, 900
EVENTS_QUEUED = 1000

# a drawer's values: (the lower, or only, drawer's code, the upper drawer's)
DRAWER = {
    "cycle": ("DISHWASHER_CYCLE_STATE", "DISHWASHER_UPPER_CYCLE_STATE"),
    "door": ("DISHWASHER_DOOR_STATUS", "DISHWASHER_UPPER_DOOR_STATUS"),
    "remaining": ("DISHWASHER_TIME_REMAINING", "DISHWASHER_UPPER_TIME_REMAINING"),
    "reminders": ("DISHWASHER_REMINDERS", "DISHWASHER_UPPER_REMINDERS"),
    "setting": ("DISHWASHER_USER_SETTING", "DISHWASHER_UPPER_USER_SETTING"),
}
COMMAND = ("DISHWASHER_REMOTE_START_COMMAND", "DISHWASHER_UPPER_REMOTE_START_COMMAND")
# A Fisher & Paykel drawer's options, chosen with its program (not each in every one: heavy and medium take all three, delicate extra
# dry and quick, fast extra dry, eco and rinse none): bit flags in an ERD the library doesn't name, 0x3086 - each chosen at a drawer and read, 2026-12-24 (DDS192EU, its single drawer; an upper's not known)
FP_OPTIONS_CODE = ("DISHWASHER_UNKNOWN_3086", None)
FP_OPTIONS = {0x02: "quick", 0x04: "sanitise", 0x40: "extra_dry"}
ACTIONS = {"start": ErdRemoteCommand.START_RESUME, "pause": ErdRemoteCommand.PAUSE, "cancel": ErdRemoteCommand.CANCEL}
REQUEST_TIMEOUT = 30

# -----------------------------------------------------------------------------------------------------------------------------------------
# -----------------------------------------------------------------------------------------------------------------------------------------


def config_load(argv):
    flags, i = {}, 1
    while i < len(argv):
        if argv[i].startswith("--"):
            key = argv[i][2:]
            if i + 1 < len(argv) and not argv[i + 1].startswith("--"):
                flags[key] = argv[i + 1]
                i += 1
            else:
                flags[key] = "true"
        i += 1
    file = flags.pop("config", CONFIG_FILE_DEFAULT)
    config = {}
    try:
        for line in Path(file).read_text().splitlines():
            text = line.strip()
            if text and not text.startswith("#") and "=" in text:
                key, value = text.split("=", 1)
                config[key.strip()] = value.strip()
    except OSError as e:
        print(f"config: could not load '{file}': {e}", file=sys.stderr)
    config.update(flags)
    print(f"config: file='{file}', " + ", ".join(f"{k}='{v}'" for k, v in config.items()))
    return config


config = config_load(sys.argv)
MQTT_SERVER = config.get("mqtt-server", "mqtt://localhost")
MQTT_CLIENT = config.get("mqtt-client", "smarthqtomqtt")
TOPIC = config.get("mqtt-topic", "smarthq")
STATE_DIR = Path(config.get("state-dir", "/var/lib/smarthqtomqtt"))
REGION = config.get("region", "EU")
REFRESH = max(int(config.get("refresh", "21600")), 60)
NAMES = {k[len("name.") :].upper(): v for k, v in config.items() if k.startswith("name.")}
SINGLE = {k[len("drawers.") :].upper() for k, v in config.items() if k.startswith("drawers.") and v.strip() == "1"}
# A Fisher & Paykel drawer's program, by its number: 4 bits of its user setting (bits 1-4), where the library reads GE's 3 (1-3) and
# names them as GE's - so its "intense" was heavy or fast, its "rinse" eco. Each chosen at a drawer and read here, 2026-12-24 (DDS192EU:
# its six); more from the config (program.<n>=<name>); else "program <n>".
FP_PROGRAMS = {1: "heavy", 2: "medium", 6: "eco", 7: "rinse", 8: "delicate", 9: "fast"} | {
    int(k[len("program.") :]): v for k, v in config.items() if k.startswith("program.") and k[len("program.") :].isdigit()
}
DEBUG = config.get("debug", "false") in ("true", "1")
TOKEN_FILE = STATE_DIR / "token.json"
USERNAME_FILE = STATE_DIR / "username"

logging.basicConfig(level=logging.DEBUG if DEBUG else logging.WARNING, format="%(name)s: %(message)s")
log = print


def now():
    return int(time.time())


def save_json(path, data):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = path.with_suffix(".new")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(data, f)
    os.replace(temporary, path)


def slug(name):
    return re.sub(r"[^a-z0-9]+", "-", str(name).lower()).strip("-") or "appliance"


# -----------------------------------------------------------------------------------------------------------------------------------------
# once: --login - the email and password asked for here (never stored), the emailed code if SmartHQ wants one; the token kept
# -----------------------------------------------------------------------------------------------------------------------------------------


async def login():
    username = input("SmartHQ account email: ").strip()
    password = getpass.getpass("SmartHQ password (not stored): ")
    async with aiohttp.ClientSession() as session:
        flow = GeSmartHqLogin(session)
        result = await flow.async_login(username, password, REGION)
        if getattr(result, "mfa_required", False):
            method = (result.mfa_methods or ["email"])[0]
            await flow.async_send_code(method)
            token = await flow.async_submit_code(input(f"the code SmartHQ sent by {method}: ").strip())
        else:
            token = result.token
    if not token or not token.get("refresh_token"):
        raise SystemExit("login: no refresh token came back")
    save_json(TOKEN_FILE, {**token, "region": REGION, "saved": now()})
    USERNAME_FILE.write_text(username + "\n")
    os.chmod(USERNAME_FILE, 0o600)
    log(f"login: done - the token is in {TOKEN_FILE}")


# -----------------------------------------------------------------------------------------------------------------------------------------
# the appliances
# -----------------------------------------------------------------------------------------------------------------------------------------


def erd(appliance, name):
    code = getattr(ErdCode, name, None)
    if code is None or code not in appliance.known_properties:
        return None
    try:
        return appliance.get_erd_value(code)
    except Exception:  # noqa: BLE001 - a value it can't read is left out
        return None


def plain(value):
    if value is None:
        return None
    if hasattr(value, "total_seconds"):
        return round(value.total_seconds() / 60)  # minutes
    if hasattr(value, "name") and hasattr(value, "value"):
        return value.name.lower()  # an enum
    return value


# an appliance's drawers: (name, index into DRAWER's and COMMAND's codes)
def layout(serial):
    return (("drawer", 0),) if serial.upper() in SINGLE else (("lower", 0), ("upper", 1))


# the program chosen on a drawer: its name - a Fisher & Paykel's by its own 4 bits of the setting's raw value (FP_PROGRAMS),
# another's as the library has it
def program_of(setting, brand):
    mode = None if setting is None else getattr(setting, "cycle_mode", None)
    if mode is None:
        return None
    if brand == "fisher_paykel":
        try:
            number = (int(str(getattr(setting, "raw_value", "")), 16) & 0x1E) >> 1
        except ValueError:
            return plain(mode)
        return FP_PROGRAMS.get(number, f"program {number}")
    return plain(mode)


# the options chosen on a drawer: a Fisher & Paykel's, by its flags (FP_OPTIONS; one not known "option 0x08"), [] none; else None
def options_of(value, brand):
    if brand != "fisher_paykel" or value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        bits = int.from_bytes(value, "big")
    elif isinstance(value, int):
        bits = value
    else:
        return None
    return [FP_OPTIONS.get(1 << b, f"option {1 << b:#04x}") for b in range(bits.bit_length()) if bits >> b & 1]


def state_of(appliance, available):
    serial = str(erd(appliance, "SERIAL_NUMBER") or appliance.mac_addr)
    brand = plain(erd(appliance, "BRAND"))
    drawers = {}
    for drawer, index in layout(serial):
        values = {key: erd(appliance, codes[index]) for key, codes in DRAWER.items()}
        if all(v is None for v in values.values()):
            continue
        reminders, setting = values["reminders"], values["setting"]
        drawers[drawer] = {
            "cycle": plain(values["cycle"]),
            "door": plain(values["door"]),
            "remaining": plain(values["remaining"]),
            "program": program_of(setting, brand),
            "options": options_of(erd(appliance, FP_OPTIONS_CODE[index]) if FP_OPTIONS_CODE[index] else None, brand),
            "remote": None if setting is None else plain(getattr(setting, "wifi_enabled", None)) == "enable",
            "reminders": None if reminders is None else {"rinse_aid": bool(getattr(reminders, "add_rinse_aid", False)),
                                                          "clean_filter": bool(getattr(reminders, "clean_filter", False)),
                                                          "sanitized": bool(getattr(reminders, "sanitized", False))},
        }  # fmt: skip
    error = erd(appliance, "DISHWASHER_ERROR")
    counts = erd(appliance, "DISHWASHER_CYCLE_COUNTS")
    values = {}
    for code in appliance.known_properties:
        try:
            values[getattr(code, "name", str(code))] = str(appliance.get_erd_value(code))
        except Exception:  # noqa: BLE001
            pass
    return {
        "serial": serial,
        "name": NAMES.get(serial.upper(), serial),
        "model": plain(erd(appliance, "MODEL_NUMBER")),
        "brand": brand,
        "type": plain(appliance.appliance_type),
        "available": available,
        "error": None if error is None else {"active": bool(getattr(error, "active", False)), "id": getattr(error, "id", None)},
        "drawers": drawers,
        "cycles": None if counts is None else getattr(counts, "completed", None),
        "values": dict(sorted(values.items())),
    }


# the changes worth an event: a drawer's door, cycle, remote start, reminders; the error; availability
def changes(before, after):
    events, name = [], after["name"]
    for drawer, now_ in after["drawers"].items():
        was = before.get("drawers", {}).get(drawer, {})
        for field in ("door", "cycle", "remote", "reminders"):
            if was.get(field) != now_.get(field):
                where = {} if drawer == "drawer" else {"drawer": drawer}  # a single drawer: just the device
                events.append({"type": field.rstrip("s"), "device": name, **where, field: now_.get(field), "was": was.get(field)})
    if before.get("error") != after["error"]:
        events.append({"type": "error", "device": name, "error": after["error"], "was": before.get("error")})
    if before.get("available") != after["available"]:
        events.append({"type": "available", "device": name, "available": after["available"], "was": before.get("available")})
    return events


# -----------------------------------------------------------------------------------------------------------------------------------------
# -----------------------------------------------------------------------------------------------------------------------------------------


class Bridge:
    def __init__(self):
        self.states = {}  # mac -> the last published state
        self.appliances = {}  # mac -> the SDK's appliance
        self.available = {}  # mac -> bool
        self.online = False
        self.events = asyncio.Queue(maxsize=EVENTS_QUEUED)
        self.mqtt = None
        self.client = None  # the SmartHQ client while it runs
        self.refreshing = set()  # macs whose full state was asked for: published when it comes, changed or not
        self.stopping = False

    async def publish(self, subtopic, payload, retain=False):
        if self.mqtt is not None:
            try:
                await self.mqtt.publish(f"{TOPIC}/{subtopic}", payload if isinstance(payload, str) else json.dumps(payload), retain=retain)
            except aiomqtt.MqttError as e:
                log(f"mqtt: publish {subtopic}: {e}")

    def event(self, payload):
        payload = {**payload, "ts": now()}
        if DEBUG:
            log(f"event: {json.dumps(payload)}")
        try:
            self.events.put_nowait(payload)
        except asyncio.QueueFull:
            pass

    async def status(self, online):
        self.online = online
        await self.publish("status", "online" if online else "offline", retain=True)

    async def update(self, appliance, force=False):
        self.appliances[appliance.mac_addr] = appliance
        state = state_of(appliance, self.available.get(appliance.mac_addr, True))
        before = self.states.get(appliance.mac_addr)
        if force or before != state:
            self.states[appliance.mac_addr] = state
            await self.publish(f"devices/{slug(state['name'])}", {**state, "ts": now()}, retain=True)
            for e in changes(before, state) if before else []:
                self.event(e)
                log(f"change: {e['device']}{' ' + e['drawer'] if 'drawer' in e else ''}: {e['type']} {e.get(e['type'] + 's', e.get(e['type']))}")

    # ---- SmartHQ

    async def run_smarthq(self, session):
        if not TOKEN_FILE.exists():
            raise RuntimeError(f"no token in {TOKEN_FILE}: run with --login first")
        token = json.loads(TOKEN_FILE.read_text())
        username = USERNAME_FILE.read_text().strip() if USERNAME_FILE.exists() else ""
        client = GeWebsocketClient(username, "", region=token.get("region", REGION), event_loop=asyncio.get_running_loop(), refresh_token=token["refresh_token"])
        self.client = client

        def keep_token():  # SmartHQ may hand out a new refresh token as it logs in again: kept, so a restart has the current one
            if client.refresh_token and client.refresh_token != token["refresh_token"]:
                token["refresh_token"] = client.refresh_token
                save_json(TOKEN_FILE, {**token, "saved": now()})
                log("smarthq: a new refresh token, kept")

        async def connected(_):
            keep_token()
            log("smarthq: connected")
            await self.status(True)

        async def disconnected(_):
            log("smarthq: disconnected")
            await self.status(False)

        async def initial(appliance):
            self.available.setdefault(appliance.mac_addr, True)
            await self.update(appliance, force=appliance.mac_addr not in self.states)
            state = self.states[appliance.mac_addr]
            log(
                f"smarthq: {state['name']} ({state['brand']} {state['model']}, {state['type']}): "
                + "; ".join(f"{d} door {v['door']}, cycle {v['cycle']}" for d, v in state["drawers"].items())
            )

        async def changed(data):
            appliance = data[0]
            await self.update(appliance)

        async def availability(appliance, available):
            self.available[appliance.mac_addr] = available
            await self.update(appliance)

        client.add_event_handler(EVENT_CONNECTED, connected)
        client.add_event_handler(EVENT_DISCONNECTED, disconnected)
        client.add_event_handler(EVENT_APPLIANCE_INITIAL_UPDATE, initial)
        client.add_event_handler(EVENT_APPLIANCE_STATE_CHANGE, changed)
        client.add_event_handler(EVENT_APPLIANCE_AVAILABLE, lambda a: availability(a, True))
        client.add_event_handler(EVENT_APPLIANCE_UNAVAILABLE, lambda a: availability(a, False))

        async def received(data):  # any update from SmartHQ, changed or not
            appliance = data[0]
            if appliance.mac_addr in self.refreshing:
                self.refreshing.discard(appliance.mac_addr)
                await self.update(appliance, force=True)

        async def refresh():  # on the clock: each appliance's full state, afresh
            while True:
                await asyncio.sleep((int(time.time()) // REFRESH + 1) * REFRESH - time.time())
                if not self.online:
                    log("smarthq: refresh: not connected, skipped")
                    await self.status(False)  # its beat, as it is
                    continue
                await self.status(True)  # its beat: still connected, said again - so the archive's days have it too
                for mac, appliance in list(self.appliances.items()):
                    self.refreshing.add(mac)
                    try:
                        await client.async_request_update(appliance)
                    except Exception as e:  # noqa: BLE001 - the next one, then
                        self.refreshing.discard(mac)
                        log(f"smarthq: refresh: {self.states[mac]['name']}: {type(e).__name__}: {e}")

        client.add_event_handler(EVENT_APPLIANCE_UPDATE_RECEIVED, received)
        refresher = asyncio.create_task(refresh())
        try:
            await client.async_get_credentials_and_run(session)  # returns when disconnect() is asked for, or it gives up reconnecting
        finally:
            refresher.cancel()
            self.refreshing.clear()
            keep_token()
            self.client = None

    async def smarthq_forever(self):
        delay = RECONNECT_MIN
        while not self.stopping:
            started = time.time()
            async with aiohttp.ClientSession() as session:
                try:
                    await self.run_smarthq(session)
                    if not self.stopping:
                        log("smarthq: its client ended")
                except asyncio.CancelledError:
                    raise
                except Exception as e:  # noqa: BLE001 - log it, and start again
                    log(f"smarthq: {type(e).__name__}: {e}")
                finally:
                    if self.online:
                        await self.status(False)
            if self.stopping:
                break
            if time.time() - started > RECONNECT_MAX:
                delay = RECONNECT_MIN
            log(f"smarthq: reconnecting in {delay}s")
            await asyncio.sleep(delay)
            delay = min(delay * 2, RECONNECT_MAX)

    # ---- requests: {"device","drawer","action"}

    async def request(self, payload):
        try:
            request = json.loads(payload)
            if not isinstance(request, dict):
                raise ValueError("not a JSON object")
        except ValueError as e:
            self.event({"type": "request", "ok": False, "error": f"not understood: {e}", "request": payload[:200]})
            return
        try:
            device, drawer, action = str(request.get("device", "")), request.get("drawer"), request.get("action")
            if action not in ACTIONS:
                raise ValueError(f"action: one of {', '.join(ACTIONS)}")
            mac = next((m for m, st in self.states.items() if device.lower() in (st["name"].lower(), st["serial"].lower())), None)
            if mac is None:
                raise ValueError(f"no appliance '{device}' (known: {', '.join(st['name'] for st in self.states.values())})")
            state = self.states[mac]
            drawers = dict(layout(state["serial"]))
            if drawer is None and len(drawers) == 1:
                drawer = next(iter(drawers))
            if drawer not in state["drawers"]:
                raise ValueError(f"drawer: one of {', '.join(state['drawers'])}")
            if not self.online:
                raise ValueError("not connected to SmartHQ")
            if action == "start" and not state["drawers"][drawer]["remote"]:
                raise ValueError(f"{state['name']}{'' if drawer == 'drawer' else ' ' + drawer}: remote start isn't enabled on the drawer (its remote button, drawer closed)")
            task = asyncio.create_task(self.appliances[mac].async_set_erd_value(getattr(ErdCode, COMMAND[drawers[drawer]]), ACTIONS[action]))
            finished, _ = await asyncio.wait({task}, timeout=REQUEST_TIMEOUT)
            if not finished:
                task.cancel()
                raise TimeoutError(f"no answer from SmartHQ in {REQUEST_TIMEOUT}s")
            task.result()
            log(f"request: {state['name']}{'' if drawer == 'drawer' else ' ' + drawer}: {action} sent")
            where = {} if drawer == "drawer" else {"drawer": drawer}
            self.event({"type": "request", "ok": True, "device": state["name"], **where, "action": action})
        except Exception as e:  # noqa: BLE001 - each refusal goes back as an event
            log(f"request: refused: {e}")
            self.event({"type": "request", "ok": False, "error": str(e), "request": request})

    # ---- MQTT

    async def mqtt_forever(self):
        url = urlparse(MQTT_SERVER if "://" in MQTT_SERVER else f"mqtt://{MQTT_SERVER}")
        will = aiomqtt.Will(f"{TOPIC}/status", "offline", retain=True)
        while True:
            try:
                async with aiomqtt.Client(url.hostname or "localhost", port=url.port or 1883, identifier=f"{MQTT_CLIENT}-{secrets.token_hex(3)}", will=will) as client:
                    self.mqtt = client
                    log(f"mqtt: connected to {MQTT_SERVER}, publishing {TOPIC}/#")
                    await self.status(self.online)
                    for state in self.states.values():
                        await self.publish(f"devices/{slug(state['name'])}", {**state, "ts": now()}, retain=True)
                    await client.subscribe(f"{TOPIC}/request")

                    async def events():
                        while True:
                            await self.publish("events", await self.events.get())

                    sender = asyncio.create_task(events())
                    try:
                        async for message in client.messages:
                            asyncio.create_task(self.request(message.payload.decode(errors="replace")))
                    finally:
                        sender.cancel()
            except aiomqtt.MqttError as e:
                log(f"mqtt: {e}, reconnecting in 5s")
            self.mqtt = None
            await asyncio.sleep(5)


async def main():
    log(f"smarthqtomqtt: SmartHQ ({REGION}), to {MQTT_SERVER} {TOPIC}/#, refreshed every {REFRESH}s")
    bridge = Bridge()
    tasks = [asyncio.create_task(bridge.mqtt_forever()), asyncio.create_task(bridge.smarthq_forever())]
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    log("stopping")
    await bridge.status(False)
    # the SDK swallows cancelling (and would reconnect): it's stopped by its own disconnect(), and only then are the tasks cancelled
    bridge.stopping = True
    if bridge.client is not None:
        try:
            await asyncio.wait_for(bridge.client.disconnect(), 10)
        except Exception:  # noqa: BLE001 - on the way out
            pass
    await asyncio.wait({tasks[1]}, timeout=10)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    logging.getLogger("asyncio").setLevel(logging.CRITICAL)
    gc.collect()
    await asyncio.sleep(0.5)


if __name__ == "__main__":
    asyncio.run(login() if config.get("login") == "true" else main())
