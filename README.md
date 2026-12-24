# smarthqtomqtt

SmartHQ appliances to MQTT and back, from SmartHQ's cloud (GE Appliances', Fisher & Paykel's and Haier's): each appliance's
state, retained, so a subscription gets them all at once and then their changes; each change as it happens; and requests to
start, pause and cancel a drawer's cycle. Written for two Fisher & Paykel DishDrawers (DDS192EU, single drawers); it handles
SmartHQ's dishwashers, DishDrawers single or double.

One of a small family of single-purpose *tomqtt bridges (lgthinqtomqtt, yaletomqtt, plejdtomqtt, ...) that share a config
convention.

## How it works

The appliances come from SmartHQ through [gehomesdk](https://github.com/simbaja/gehome), the library the
[ha_gehome](https://github.com/simbaja/ha_gehome) Home Assistant integration is built on. It talks SmartHQ's own API, the one
the app uses: GE's public developer API (and GE's official integration, and the Node libraries on it) doesn't carry Fisher &
Paykel appliances yet. A websocket keeps each appliance's values live: every change is pushed, nothing is polled.

SmartHQ pushes only changes, so an idle appliance says nothing (the drawers can go days without a word). So every `refresh`
seconds, on the clock (by default 00:00, 06:00, 12:00 and 18:00 UTC), each appliance's full state is asked of SmartHQ afresh and published
when it comes, changed or not: its topic is then never more than 6 hours old while the appliance is there, and an absence
means something. `smarthq/status` is said again then too (its beat): said only at the connection, it would be gone from an
archive's last few days while the bridge ran on.

It logs in once (`make login`: the account's email and password, asked for and never stored, and the code SmartHQ emails if it
asks for one); the refresh token it gets is kept in the state directory, root only, and replaced when SmartHQ rotates it.

**Remote start** is the drawer's own: its remote button, pressed with the drawer closed, enables it (`"remote":true`) for the
program chosen on the drawer; opening the drawer cancels it. A start is refused here unless the drawer has it enabled.

Not affiliated with GE Appliances, Fisher & Paykel or Haier.

## MQTT

| topic | retained | |
|---|---|---|
| `smarthq/devices/<name>` | yes | the appliance — see below |
| `smarthq/events` | no | each change, and each request's outcome — see below |
| `smarthq/status` | yes | `online` (connected to SmartHQ) or `offline`; again each `refresh` |
| `smarthq/request` | — | see below |

`<name>` is the name configured for the appliance's serial number (`name.<SERIAL>=`), else the serial.

SmartHQ calls every DishDrawer a double, and reports an upper drawer's values for a single one too: a single drawer is
configured as one (`drawers.<SERIAL>=1`), and then it's `"drawers":{"drawer":{…}}`, and its requests need no `drawer`.

```
{"serial":"ABC123456","name":"dishdrawer-1","model":"DDS192EU","brand":"fisher_paykel","type":"dual_dish_washer",
 "available":true,"error":{"active":false,"id":0},"cycles":256,
 "drawers":{"drawer":{"cycle":"na","door":"open","remaining":24,"program":"eco","options":[],"remote":false,
                      "reminders":{"rinse_aid":true,"clean_filter":false,"sanitized":false}}},
 "values":{...every value as SmartHQ reports it...},"ts":…}
```

`cycle`: `na` (none), `pre_wash`, `sensing`, `main_wash`, `drying`, `sanitizing`, `rinsing`, `pause`. `remaining` is minutes.
`program` is the one chosen on the drawer. A Fisher & Paykel drawer keeps it in 4 bits of its user setting (bits 1-4), where the
SmartHQ library reads GE's 3 (1-3) and names them as GE's - its "intense" was heavy or fast, its "rinse" eco, its "auto" delicate. So a
Fisher & Paykel's is read here from the raw value, each chosen at a drawer (DDS192EU, 2026-12-24; its order on the drawer, cycling):
heavy (1), medium (2), eco (6), fast (9), delicate (8), rinse (7). One not known is `program <n>`: name it in the config,
`program.<n>=<name>`. Another brand's is as the library names it (`auto`, `eco`, `intense`, `delicate`, ...).
`options` are those chosen with it - a Fisher & Paykel's `quick`, `sanitise`, `extra_dry` (not each in every program: heavy and medium take
all three, delicate extra dry and quick, fast extra dry, eco and rinse none) - bit flags in a value the library doesn't name (0x3086: quick 0x02, sanitise 0x04, extra dry 0x40, read at a drawer 2026-12-24);
one not known is `option 0x08`; `[]` none; null for an upper drawer (its flags not known yet) or another brand. With the drawer idle,
`remaining` is how long its program and options will take. `cycles` is the count completed.

Events — with `"drawer"` (`lower`, `upper`) for a double's:

```
{"type":"door","device":"dishdrawer-1","door":"closed","was":"open","ts":…}
{"type":"cycle","device":"dishdrawer-1","cycle":"main_wash","was":"pre_wash","ts":…}
{"type":"remote","device":"dishdrawer-1","remote":true,"was":false,"ts":…}
{"type":"reminder","device":"dishdrawer-1","reminders":{...},"was":{...},"ts":…}
{"type":"error","device":"dishdrawer-1","error":{"active":true,"id":…},"was":{...},"ts":…}
{"type":"available","device":"dishdrawer-1","available":false,"was":true,"ts":…}
{"type":"request","ok":true,"device":"dishdrawer-1","action":"start","ts":…}
{"type":"request","ok":false,"error":"…","request":{…},"ts":…}                       a request refused
```

Requests — the appliance by name or serial, and `drawer` (`lower`, `upper`) for a double:

```
mosquitto_pub -t smarthq/request -m '{"device":"dishdrawer-1","action":"start"}'
mosquitto_pub -t smarthq/request -m '{"device":"dishdrawer-1","action":"pause"}'
mosquitto_pub -t smarthq/request -m '{"device":"dishdrawer-2","drawer":"upper","action":"cancel"}'      a double
```

The result shows on `smarthq/devices/…` and `smarthq/events`.

## Build and install

Python 3.10 or newer, and python3-venv; the dependencies (`requirements.txt`) go in `.venv`.

    make                    # the venv
    make login              # once: the SmartHQ login, its token kept in the state directory
    make test               # run against the local .cfg, with debug
    make lint

**Host-specific config convention:** the Makefile installs `smarthqtomqtt.<hostname>.cfg` if it exists, otherwise the generic
`smarthqtomqtt.cfg`. The config holds no secrets: the token is in the state directory.

    make install            # config  -> /etc/default/smarthqtomqtt
                            # unit    -> smarthqtomqtt.service (enabled, restarted), running from this directory
    make restart

## Configuration

A `key=value` config file (`--config <file>`, default `smarthqtomqtt.cfg`); each key is also a `--key value` flag.

| key | default | |
|---|---|---|
| `mqtt-server` | `mqtt://localhost` | broker URL |
| `mqtt-client` | `smarthqtomqtt` | client id (prefix) |
| `mqtt-topic` | `smarthq` | the topics' prefix |
| `region` | `EU` | the SmartHQ account's region (`EU`, `US`) |
| `state-dir` | `/var/lib/smarthqtomqtt` | the token (root only) |
| `refresh` | `21600` | seconds between fresh reads, published changed or not (on the clock; min 60) |
| `name.<SERIAL>` | the serial | an appliance's topic name |
| `program.<n>` | the six above | a Fisher & Paykel program's name, by its number (as `program <n>` shows an unknown one) |
| `drawers.<SERIAL>` | `2` | `1`: a single drawer |
| `debug` | `false` | log every event, and the SDK's own debug |

## License

CC BY-NC-SA 4.0 — see [LICENSE](LICENSE).
