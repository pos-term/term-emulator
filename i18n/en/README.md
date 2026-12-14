# term-emulator

> **Language:** English | [Русский](../../README.md)

POS terminal emulator on Raspberry Pi: amount entry and operation confirmation via GPIO (three buttons), transaction status indication, local event queue on network failure, and publishing transactions to Kafka.

> General project information and participants: https://github.com/pos-term/.github/blob/main/i18n/README_EN.md

## Raspberry Pi OS image

Download [Raspberry Pi OS Lite (64-bit)](https://www.raspberrypi.com/software/operating-systems/). Create an `img/` directory at the repository root and keep the downloaded `.img.xz` archive and unpacked `.img` file there. Git ignores both formats in this directory.

Run `xz -dk img/*.img.xz` from the repository root to unpack the archive and keep the original. QEMU uses a working copy of the image under `.qemu/`.

## Installing and running on Linux (Arch, CachyOS, and other Arch-based distributions)

Install the packages for emulating a Raspberry Pi 4 and preparing the boot partition.

```sh
sudo pacman -S --needed qemu-system-aarch64 dtc mtools util-linux python openssl xz
```

After unpacking the image, create a user on the first run. OpenSSL prompts for the guest login password.

```sh
./scripts/run_pi --user terminal
```

Sign in as `terminal` when `raspberrypi login:` appears. The first boot can take several minutes on x86_64. For subsequent runs, use `./scripts/run_pi`. If `img/` contains multiple `.img` files, pass the desired path as an argument. To shut down cleanly, run `sudo poweroff` inside the guest.

The launcher runs as a regular user and opens the Raspberry Pi OS console in your terminal. On x86_64, QEMU emulates ARM64 in software. The guest gets an IPv4 address through DHCP on the QEMU network.

## Running on macOS

Install Python 3 and QEMU with the `raspi4b` machine model (`brew install qemu`). First-user setup requires OpenSSL (`brew install openssl`).

On the first run, supply a login name and enter a password when OpenSSL prompts you. For a user named `terminal`, run:

```sh
./scripts/run_pi_macos --user terminal
```

Sign in when `raspberrypi login:` appears. The launcher creates a working disk under `.qemu/`. Subsequent runs reuse it:

```sh
./scripts/run_pi_macos
```

If `img/` contains multiple images, pass the path to the desired `.img` as an argument. The guest gets its address through DHCP on the QEMU user network. To shut down cleanly, run `sudo poweroff` inside the guest.

## Entering a payment and opening the local queue

With Go 1.26 or later, run these commands from the repository root:

```sh
go run ./cmd/terminal submit
go run ./cmd/terminal list
```

Enter an amount in RUB (for example, `150.00`) and confirm with `y`. The terminal stores the payment in SQLite and prints it as JSON. The `list` command reads saved payments in sequence order. The UUIDv7 and sequence number are preserved across restarts.

The defaults are `.terminal/queue.db` and terminal `term-001`. Set the path and terminal ID with flags before the command, for example `go run ./cmd/terminal -db ./demo.db -terminal-id term-002 list`.

## Sending payments and receiving results

Start Kafka and `payment-processor` from the sibling `infra` repository with `docker compose -f ../infra/docker-compose.yml up -d --build payment-processor`. Start the terminal workers in a separate console.

```sh
go run ./cmd/terminal -brokers localhost:9094 run
```

While `run` is active, use `submit` and `list` in another console with the same `-db` and `-terminal-id`. Use one `run` instance and one database per terminal ID. `-brokers` takes a comma-separated list of addresses and defaults to `localhost:9094`. Press `Ctrl+C` to stop the workers.

In `list` output, `sent_at` appears after Kafka acknowledges the event. The `result` field shows the processor's final `success` or `failed` decision. For failed payments, `reason` contains a code such as `LIMIT_EXCEEDED`. The `run` command also displays decisions as they arrive.

With the default `payment-processor` settings, use `submit` to check both outcomes. Expect `success` for `150.50` and `failed` with `LIMIT_EXCEEDED` for `100000.01`.

Build the executable for 64-bit Raspberry Pi OS and copy it to the Pi.

```sh
mkdir -p .terminal/pi
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -ldflags="-s -w" -o .terminal/pi/terminal ./cmd/terminal
```

## Testing payments in Raspberry Pi OS under QEMU

Use 64-bit Raspberry Pi OS Lite based on Debian 13 (Trixie) for the guest. On the host, start `infra` with a Kafka address the guest can use from the broker metadata. Then serve the ARM64 executable from a separate console.

```sh
KAFKA_EXTERNAL_HOST=10.0.2.2 docker compose -f ../infra/docker-compose.yml up -d --build payment-processor
python3 -m http.server 8000 --bind 127.0.0.1 --directory .terminal/pi
```

After signing in to the guest, wait for the IPv4 address `10.0.2.15`, then check the route, Kafka port and time. The launcher passes the host time to systemd at boot. Compare `date -u` with the host before submitting the first payment, especially after pausing the VM.

```sh
ip -br -4 addr
ip -4 route get 10.0.2.2
timeout 5 bash -c 'exec 3<>/dev/tcp/10.0.2.2/9094'
date -u
```

If the clocks differ and NTP has yet to synchronize, set the time from the HTTP `Date` header returned by the server on the host.

```sh
host_date=$(curl -fsSI http://10.0.2.2:8000/terminal | sed -n 's/^Date: //p' | tr -d '\r')
test -n "$host_date" && sudo date -u -s "$host_date"
```

If `kcat` is installed in the guest, run `kcat -b 10.0.2.2:9094 -L` to verify that Kafka advertises `10.0.2.2:9094`. The terminal uses this address to send payments and read results.

```sh
curl -fSLo terminal http://10.0.2.2:8000/terminal
chmod +x terminal
./terminal -brokers 10.0.2.2:9094 run >terminal.log 2>&1 &
worker=$!
./terminal submit
```

Enter `150.50` and `y`, then repeat `submit` with `100000.01`. Once both decisions appear in `terminal.log`, inspect the saved payments and shut down the guest.

```sh
cat terminal.log
./terminal list
kill -TERM "$worker"
wait "$worker"
sudo poweroff
```

## Three buttons and payment status in QEMU

Tested on QEMU `raspi4b` with 64-bit Raspberry Pi OS Trixie and kernel `6.18.65+rpt-rpi-v8`. The Linux host used the [run_pi launcher](https://github.com/pos-term/term-emulator/blob/f8c8a2272030fc0d2871f4f6a3b10cd8c32562a2/scripts/run_pi). No physical board is required.

The simplest setup also runs on a regular Linux host.

```sh
go run ./cmd/terminal -gpio-step 75 gpio
```

The default `-gpio-chip console` simulates three buttons. Enter one command per line. `+` adds one step, `-` subtracts one step down to zero, `ok` saves a positive amount in SQLite and `q` quits. The step is in kopecks and defaults to 100. The amount stays selected, so another `ok` creates a separate payment.

`Amount` shows the current selection. `Last` shows the amount, `transaction_id` and status of the last payment saved in this session. The status refreshes every 250 ms while you select the next amount.

| Display | Meaning |
| --- | --- |
| `waiting for delivery` | Queued with neither `sent_at` nor `result` |
| `waiting for decision` | Has `sent_at` and awaits `result` |
| `success` or `failed` with a reason | Has `result`, even if `sent_at` is missing |
| `SQLite save error` | Could not save a new payment. `Last` still shows the previous one |

### Testing with Kafka

Build the ARM64 executable and transfer it to the guest as described above. On the test host with the `infra` stack and `KAFKA_EXTERNAL_HOST=10.0.2.2`, run `docker compose -f ../infra/docker-compose.yml pause kafka`. In the guest, start both processes with the same database and terminal ID.

```sh
./terminal -db ./gpio.db -terminal-id pi-demo -brokers 10.0.2.2:9094 run >worker.log 2>&1 &
worker=$!
./terminal -db ./gpio.db -terminal-id pi-demo -gpio-step 5000001 gpio
```

1. Enter `ok` at zero. No payment is created. Enter `+` and `ok` on separate lines. Expect `waiting for delivery` for 50000.01 RUB.
2. Run `docker compose -f ../infra/docker-compose.yml unpause kafka` on the host. Wait for `success` with the same ID. A quick decision can arrive between refreshes.
3. Enter `+` and `ok` again. With the default processor limit, expect `failed LIMIT_EXCEEDED` for 100000.02 RUB.
4. Enter `q`, inspect both rows and stop the worker.

```sh
./terminal -db ./gpio.db -terminal-id pi-demo list
kill -TERM "$worker"
wait "$worker"
```

### Testing GPIO lines in the guest

The hardware input uses [go-gpiocdev](https://github.com/warthog618/go-gpiocdev) and three inputs with pull-ups. The QEMU test used [gpio-mockup](https://docs.kernel.org/admin-guide/gpio/gpio-mockup.html). On this image `gpiodetect` reported `gpiochip2 [gpio-mockup-A]`. Adjust the `chip` variable below if the number differs. Opening inputs on the emulated Pi 4 controller was verified with `./terminal -gpio-chip gpiochip0 gpio`. The [Pi 4 header mapping](https://pinout.xyz/) below has not been tested on physical hardware.

| Button | Line and flag | Pi 4 header pin |
| --- | --- | --- |
| + | `-gpio-plus 17` | 11 |
| − | `-gpio-minus 27` | 13 |
| OK | `-gpio-ok 22` | 15 |

Each normally open button connects its input to common GND (pin 6). In the simulation, 0 presses the button and 1 releases it. GPIO polling runs every 5 ms. Both a press and a release must be stable for 30 ms. Release all buttons at startup.

```sh
sudo modprobe gpio-mockup gpio_mockup_ranges=-1,32
udevadm settle
gpiodetect
chip=gpiochip2
./terminal -db ./mock.db -terminal-id pi-mock -gpio-chip "$chip" \
  -gpio-plus 17 -gpio-minus 27 -gpio-ok 22 -gpio-step 5000001 gpio &
panel=$!
sleep 1
level() { echo "$2" | sudo tee "/sys/kernel/debug/gpio-mockup/$chip/$1" >/dev/null; }
press() { level "$1" 0; sleep 0.15; level "$1" 1; sleep 0.15; }
press 17
level 22 0; sleep 6; level 22 1
./terminal -db ./mock.db -terminal-id pi-mock list
```

A fresh database will have one payment. Run `press 22` for another payment of the same amount. To test delivery, start `run` with `-db ./mock.db -terminal-id pi-mock` and the same Kafka address. Stop the processes and unload the test module when done.

```sh
kill -TERM "$panel"
wait "$panel"
sudo modprobe -r gpio-mockup
```

## Delivery checks

```sh
go test ./...
go test -race ./...
go vet ./...
```

From the repository root, run the replay check against a local test stack with Kafka and `payment-processor`.

```sh
KAFKA_EXTERNAL_HOST=localhost docker compose -f ../infra/docker-compose.yml up -d --build payment-processor
TEST_KAFKA_E2E_BROKERS=localhost:9094 go test -v -count=1 -run '^TestPaymentReplayWithKafka$' ./internal/kafka
```

The test uses a unique terminal ID and a temporary SQLite database. It simulates a shutdown after the Kafka acknowledgement and before the `sent_at` write, compares both copies of the payment in Kafka and checks that the processor published one decision. It then stops the consumer after saving the result and before committing the offset, publishes an identical result and checks that both deliveries after restart leave the saved payment intact.

To check broker downtime manually, run `docker compose -f ../infra/docker-compose.yml pause kafka` and use `submit`. While Kafka is paused, `list` shows the saved payment without `sent_at`. Stop `run`, execute `docker compose -f ../infra/docker-compose.yml unpause kafka` and start `run` with the same `-db` and `-terminal-id`. Once processing finishes, `list` shows a `result` for the same `transaction_id`.

After an extended shutdown, the terminal can catch up on results still retained in `pos.transaction-results.v1`. The `infra` stack retains them for three days.
