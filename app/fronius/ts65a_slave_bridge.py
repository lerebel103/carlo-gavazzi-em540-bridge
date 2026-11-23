import asyncio
import logging
import struct
import time
from threading import Event, Lock, Thread
from typing import Callable

from pymodbus import FramerType
from pymodbus.server import ModbusSerialServer, ModbusTcpServer
from pymodbus.simulator.simdata import DataType, SimData
from pymodbus.simulator.simdevice import SimDevice

from app.carlo_gavazzi import meter_data
from app.carlo_gavazzi.em540_master import MeterDataListener
from app.fronius.ts65a_data import Ts65aMeterData
from app.fronius.ts65a_slave_stats import Ts65aSlaveStats
from app.utils.idle_connection_reaper import IdleConnectionReaper
from app.utils.pdu_helper import PduHelper
from app.utils.serial_pacing import (
    FrameGate,
    SerialPacingContext,
    SerialWireBudget,
    valid_register_addresses,
)

# TEMPORARY DIAGNOSTIC — REMOVE BEFORE MERGE. See app/utils/pdu_trace_ring.py.
from app.utils.pdu_trace_ring import PduTraceRing

logger = logging.getLogger("ts65a-slave")

# Holding register function code used for async_setValues.
_FC_HOLDING_REGISTER = 3

# A specific register the Fronius client polls that this proprietary TS65A
# emulation does not otherwise implement. Returning ILLEGAL_DATA_ADDRESS for it
# makes the client fault and disconnect, so we serve it as a zero-valued
# compatibility register in the datastore (see _TS65A_STATIC_REGISTERS) and
# observe/log reads of it via the PDU trace hook.
_COMPAT_ZERO_REGISTER = 50000

# Pre-compiled struct for FLOAT32 → 2 registers (big-endian)
_STRUCT_FLOAT32 = struct.Struct(">f")
_STRUCT_2H = struct.Struct(">2H")

# Serial frame-latching ANCHOR registers. These are the SunSpec holding-register
# NUMBERS for AC power / per-phase AC power as served in _TS65A_STATIC_REGISTERS
# (Ac power value 40097 plus the three per-phase AC power starts 40099/40101/
# 40103) — the FLOAT32 power values a real Fronius client reads every polling
# cycle. (Unlike the EM540 map, this proprietary TS65A layout is keyed directly
# by those SunSpec register numbers, so the anchor values ARE the served
# addresses — they are not register_number-1 protocol offsets.) They are the
# per-cycle heartbeat the serial latch paces off: an anchor-overlapping read
# starts a new cycle (wait for a fresh upstream frame and pin it); every other
# block of the cycle serves coherently from that pin. Mirrors the EM540
# power-anchor rationale using the Fronius equivalent power registers. This is a
# protocol property of the served map, not a user tunable.
#
# Only the SINGLE primary cycle-start anchor advances the pin (at most one
# advance per client cycle); the secondary per-phase power anchors (40099/40101/
# 40103) and every other block serve coherently from that pin as follow-on reads.
# The aggregate AC power value (40097) is the primary anchor because it is the
# first power read a real Fronius client issues each cycle.
_SERIAL_PACING_ANCHORS: frozenset[int] = frozenset({40097, 40099, 40101, 40103})
_SERIAL_PACING_PRIMARY_ANCHOR: int = 40097

# Static register layout for the Fronius Smart Meter TS 65A-3 SunSpec model.
# Addresses are 0-based Modbus protocol addresses (register number - 1).
# Each tuple is (address, values_list).
_TS65A_STATIC_REGISTERS: tuple[tuple[int, list[int]], ...] = (
    (768, [0]),
    (1706, [0]),
    (40000, [21365, 28243]),
    (40002, [1]),
    (40003, [65]),
    # Manufacturer "Fronius"
    (40004, [18034, 28526, 26997, 29440, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
    # Device Model "Smart Meter TS 65A-3"
    (40020, [21357, 24946, 29728, 19813, 29797, 29216, 21587, 8246, 13633, 11571, 0, 0, 0, 0, 0, 0]),
    (40036, [15472, 29289, 28001, 29305, 15872, 0, 0, 0]),  # Options N/A
    (40044, [12590, 14592, 0, 0, 0, 0, 0, 0]),  # Software Version N/A
    # Serial Number: 000001
    (40052, [48, 48, 48, 48, 48, 48, 48, 49, 0, 0, 0, 0, 0, 0, 0, 1]),
    (40068, [3]),  # Modbus TCP Address
    (40069, [213]),  # Meter Type
    (40070, [124]),  # Modbus Length
    (40071, [0, 0]),  # Ac Current Total
    (40073, [0, 0]),  # Ac Current Phase A
    (40075, [0, 0]),  # Ac Current Phase B
    (40077, [0, 0]),  # Ac Current Phase C
    (40079, [0, 0]),  # Ac voltage average phase to neutral value
    (40081, [0, 0]),  # Ac voltage phase A to neutral value
    (40083, [0, 0]),  # Ac voltage phase B to neutral value
    (40085, [0, 0]),  # Ac voltage phase C to neutral value
    (40087, [0, 0]),  # Ac voltage average phase to phase value
    (40089, [0, 0]),  # Ac voltage phase ab value
    (40091, [0, 0]),  # Ac voltage phase bc value
    (40093, [0, 0]),  # Ac voltage phase ca value
    (40095, [0, 0]),  # Ac Frequency
    (40097, [0, 0]),  # Ac power value
    (40099, [0, 0]),  # Ac power phase A value
    (40101, [0, 0]),  # Ac power phase B value
    (40103, [0, 0]),  # Ac power phase C value
    (40105, [0, 0]),  # Ac apparent power value (VA)
    (40107, [0, 0]),  # Ac apparent power phase A value (VA)
    (40109, [0, 0]),  # Ac apparent power phase B value (VA)
    (40111, [0, 0]),  # Ac apparent power phase C value (VA)
    (40113, [0, 0]),  # Ac reactive power value (VAr)
    (40115, [0, 0]),  # Ac reactive power phase A value (VAr)
    (40117, [0, 0]),  # Ac reactive power phase B value (VAr)
    (40119, [0, 0]),  # Ac reactive power phase C value (VAr)
    (40121, [0, 0]),  # Ac power factor value
    (40123, [0, 0]),  # Ac power factor phase A value
    (40125, [0, 0]),  # Ac power factor phase B value
    (40127, [0, 0]),  # Ac power factor phase C value
    (40129, [0, 0]),  # Total Watt Hours exported (Wh)
    (40131, [0, 0]),  # Total Watt Hours exported phase A (Wh)
    (40133, [0, 0]),  # Total Watt Hours exported phase B (Wh)
    (40135, [0, 0]),  # Total Watt Hours exported phase C (Wh)
    (40137, [0, 0]),  # Total Watt Hours imported (Wh)
    (40139, [0, 0]),  # Total Watt Hours imported phase A (Wh)
    (40141, [0, 0]),  # Total Watt Hours imported phase B (Wh)
    (40143, [0, 0]),  # Total Watt Hours imported phase C (Wh)
    (40145, [0, 0]),  # Total VA Hours exported (VAh)
    (40147, [0, 0]),  # Total VA Hours exported phase A (VAh)
    (40149, [0, 0]),  # Total VA Hours exported phase B (VAh)
    (40151, [0, 0]),  # Total VA Hours exported phase C (VAh)
    (40153, [0, 0]),  # Total VA Hours imported (VAh)
    (40155, [0, 0]),  # Total VA Hours imported phase A (VAh)
    (40157, [0, 0]),  # Total VA Hours imported phase B (VAh)
    (40159, [0, 0]),  # Total VA Hours imported phase C (VAh)
    (
        40161,
        [
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
            32704,
            0,
        ],
    ),
    (40193, [0, 0]),  # Event
    (40195, [65535, 0]),  # End Block
    # Compatibility register (see _COMPAT_ZERO_REGISTER). A Fronius client polls
    # address 50000 (2 registers) which this proprietary TS65A layout does not
    # otherwise define; serve it as zeros so the read succeeds instead of
    # returning ILLEGAL_DATA_ADDRESS (which made the client fault/disconnect).
    (50000, [0, 0]),
)


def _build_ts65a_simdata(slave_id: int) -> SimDevice:
    """Build a SimDevice for the TS65A register layout.

    The layout is flattened to individual register entries to avoid address
    overlap issues (e.g. the 50-register scale factor block at 40161 spans
    into the Event/End Block addresses at 40193/40195).
    """
    values: dict[int, int] = {}
    for addr, vals in _TS65A_STATIC_REGISTERS:
        for i, v in enumerate(vals):
            values[addr + i] = v

    simdata = [SimData(addr, values=[val], datatype=DataType.UINT16) for addr, val in sorted(values.items())]
    return SimDevice(slave_id, simdata=simdata)


class Ts65aSlaveBridge(MeterDataListener):
    def __init__(self, config):
        self._config = config
        self.host = config.host
        self.port: int = config.port
        self._slave_id: int = config.slave_id
        self._pdu_helper = PduHelper(
            logger,
            lambda: self._config.update_timeout,
            served_device_ids={self._slave_id},
            # Observe (and rate-limited log) reads of the compatibility register
            # so its polling can be monitored, regardless of which client issues
            # them. The register itself is served with zeros from the datastore
            # (see _TS65A_STATIC_REGISTERS), so the read succeeds normally rather
            # than returning ILLEGAL_DATA_ADDRESS.
            log_read_addresses={_COMPAT_ZERO_REGISTER},
        )
        self._stats = Ts65aSlaveStats()
        logger.setLevel(config.log_level)

        # TEMPORARY DIAGNOSTIC — REMOVE BEFORE MERGE.
        # Always-on ring buffer of serial exchanges (raw bytes + decoded PDUs,
        # both directions). Dumped as one CSV log block when register 50000 is
        # read, so the exchanges leading into the inverter's fault probe can be
        # reconstructed. Capture is inline+cheap; the dump runs off-loop on the
        # ring's own daemon worker (see app/utils/pdu_trace_ring.py).
        self._trace_ring = PduTraceRing(logger)

        self.meter_data = Ts65aMeterData(
            config.smoothing_window_seconds,
            config.grid_feed_in_hard_limit,
            logger,
            self._stats,
        )

        device = _build_ts65a_simdata(self._slave_id)

        self._server = ModbusTcpServer(
            framer=FramerType.SOCKET,
            context=device,
            address=(self.host, self.port),
            trace_pdu=self._pdu_helper.on_pdu,
            trace_connect=self._trace_connect,
        )
        self._serial_server: ModbusSerialServer | None = None
        # ModbusSerialServer.__init__() calls asyncio.get_running_loop() and binds its
        # transport to whatever loop is running at construction time. Building it here
        # (on the main event loop, during process_loop() setup) would bind it to the
        # wrong loop, since serve_forever() actually runs on the dedicated server loop
        # created in start(). So construction is deferred to _run_server() below, which
        # runs on that dedicated loop. self._device is retained for that purpose.
        self._device = device
        self._dynamic_start_address: int = 40071
        self._dynamic_register_buffer: list[int] = [0] * (len(self._dynamic_values()) * 2)
        self._server_loop: asyncio.AbstractEventLoop | None = None
        self._servers: list[ModbusTcpServer | ModbusSerialServer] = [self._server]

        # Serial frame-latching: identical mechanism to the EM540 bridge. A
        # per-bridge monotonic generation counter bumped on each successful write,
        # and a gate (created in _build_serial_server on the server loop) that
        # wakes a blocked serial read. Serial-only and structural — the TCP server
        # (_server) context is untouched.
        self._frame_generation: int = 0
        self._serial_gate: FrameGate | None = None
        self._serial_pacing_max_wait_s: float = self._effective_serial_pacing_max_wait_s()

        # Direct access to the SimRuntime register array for lock-based writes.
        # This avoids routing writes through the server event loop (which caused
        # starvation deadlocks when many downstream connections saturated the loop).
        # After construction, server.context is a SimCore wrapping the SimDevice.
        sim_core = self._server.context
        sim_runtime = sim_core.devices[self._slave_id]
        block_key = "x" if "x" in sim_runtime.block else "h"
        if block_key not in sim_runtime.block:
            raise RuntimeError(f"SimRuntime has no register block (available keys: {list(sim_runtime.block.keys())})")
        self._reg_start_address: int = sim_runtime.block[block_key][0]
        self._registers: list[int] = sim_runtime.block[block_key][2]
        # Addresses the datastore actually defines, for the serial pacing proxy's
        # ILLEGAL_ADDRESS fidelity (Finding B2). The TS65A map is sparse (e.g.
        # 50000 is served but 49999 is an undefined gap), so a paced read into a
        # gap must fall through to the core instead of serving snapshot zeros.
        self._valid_addresses: frozenset[int] = valid_register_addresses(sim_runtime, block_key)
        self._reg_lock: Lock = Lock()

        # Idle connection reaper — close connections with no PDU activity
        self._reaper = IdleConnectionReaper(self._server, server_label="ts65a-tcp")
        self._reaper.install()

    def _trace_connect(self, connect):
        logger.debug("Client connection to TCP server: %s", connect)
        if connect:
            self._stats.tcp_client_count += 1
            logger.info("Downstream TS65A client connected (total: %d).", self._stats.tcp_client_count)
        else:
            self._stats.tcp_client_count -= 1
            self._stats.tcp_client_disconnect_count += 1
            logger.info("Downstream TS65A client disconnected (total: %d).", self._stats.tcp_client_count)
        self._stats.changed()

    def _serial_trace_connect(self, connect):
        logger.debug("Client connection to serial server: %s", connect)
        if connect:
            logger.info("Downstream TS65A serial client connected.")
        else:
            logger.info("Downstream TS65A serial client disconnected.")

    def _serial_trace_packet(self, sending, data):
        """TEMPORARY DIAGNOSTIC — REMOVE BEFORE MERGE.

        Raw byte-layer trace hook. Fires before framing on rx and after framing
        on tx, so it captures corrupt/partial frames and CRC errors that never
        produce a decoded PDU. Capture only, then pass the bytes through
        unchanged.
        """
        self._trace_ring.record_packet(sending, data)
        return data

    def _serial_trace_pdu(self, flag, pdu):
        """Serial trace hook: record request activity, then run shared PDU logic.

        Serial has no transport connect/disconnect events, so downstream client
        presence is inferred from request activity. ``flag`` is False for
        incoming requests and True for outgoing responses; only incoming
        requests count as client activity.
        """
        if not flag:
            self._stats.serial.record_request(time.monotonic())

        # TEMPORARY DIAGNOSTIC — REMOVE BEFORE MERGE.
        # Inbound requests (flag is False) are recorded here, before the PDU
        # helper runs, and drive the dump trigger: dump when the inverter READS
        # the compatibility register 50000 (its fault probe). Gate on read
        # function codes (3 = read holding, 4 = read input) so an unrelated write
        # to 50000 cannot consume the cooldown and suppress the real dump.
        if not flag:
            self._trace_ring.record_pdu(flag, pdu)
            if getattr(pdu, "address", None) == _COMPAT_ZERO_REGISTER and getattr(pdu, "function_code", None) in (3, 4):
                self._trace_ring.request_dump(f"read {_COMPAT_ZERO_REGISTER}")
            return self._pdu_helper.on_pdu(flag, pdu)

        # Outbound (flag is True): on_pdu may REPLACE the response with an
        # ExceptionResponse when the stale-data circuit is open. Record the PDU
        # actually returned (and therefore framed/sent), not the pre-helper one,
        # so the trace does not show a normal response while the wire carried an
        # exception — the exact mismatch this diagnostic exists to explain.
        result = self._pdu_helper.on_pdu(flag, pdu)
        self._trace_ring.record_pdu(flag, result)
        return result

    def _effective_serial_pacing_max_wait_s(self) -> float:
        """Resolve the configured serial frame-latching cap from config.

        Returns 0.0 (disabled, pass-through) when pacing is disabled via
        ``pacing_enabled=False`` or a non-positive ``pacing_max_wait_s``;
        otherwise the configured ``pacing_max_wait_s``. The per-request wire
        budget that bounds this cap to fit the serial client's read deadline is
        applied inside ``SerialPacingContext`` via the ``SerialWireBudget`` built
        in ``_serial_wire_budget`` (Finding 2).
        """
        serial_cfg = self._config.serial
        if not getattr(serial_cfg, "pacing_enabled", True):
            return 0.0
        return max(0.0, getattr(serial_cfg, "pacing_max_wait_s", 0.0))

    def _serial_wire_budget(self) -> SerialWireBudget:
        """Build the per-request serialization budget from the serial line settings."""
        serial_cfg = self._config.serial
        return SerialWireBudget(
            baudrate=serial_cfg.baudrate,
            bytesize=serial_cfg.bytesize,
            parity=serial_cfg.parity,
            stopbits=serial_cfg.stopbits,
            client_read_timeout_ms=getattr(serial_cfg, "client_read_timeout_ms", 200),
        )

    def _build_serial_server(self) -> ModbusSerialServer:
        """Construct the downstream serial server.

        Must be called from within the coroutine running on the dedicated
        server event loop (see start()), since ModbusSerialServer.__init__()
        calls asyncio.get_running_loop() and binds its transport to whatever
        loop is running at construction time.
        """
        serial_server = ModbusSerialServer(
            framer=FramerType.RTU,
            context=self._device,
            port=self._config.serial.port,
            baudrate=self._config.serial.baudrate,
            parity=self._config.serial.parity,
            bytesize=self._config.serial.bytesize,
            stopbits=self._config.serial.stopbits,
            timeout=self._config.serial.timeout,
            handle_local_echo=self._config.serial.handle_local_echo,
            # TEMPORARY DIAGNOSTIC — REMOVE BEFORE MERGE (trace_packet hook).
            trace_packet=self._serial_trace_packet,
            trace_pdu=self._serial_trace_pdu,
            trace_connect=self._serial_trace_connect,
        )
        # Install the serial-only frame-latching proxy. Created HERE because this
        # method runs on the dedicated server loop, so the gate's asyncio primitive
        # binds to that loop. The TCP server (_server) context is untouched —
        # serial-only is structural.
        self._serial_gate = FrameGate()
        serial_server.context = SerialPacingContext(
            self._server.context,
            self._serial_gate,
            self._pdu_helper,
            self._serial_pacing_max_wait_s,
            reg_start_address=self._reg_start_address,
            wire_budget=self._serial_wire_budget(),
            anchors=_SERIAL_PACING_ANCHORS,
            primary_anchor=_SERIAL_PACING_PRIMARY_ANCHOR,
            valid_addresses=self._valid_addresses,
            # Hz 'Serial Read Rate' source: count one tick per primary cycle-start
            # pin advance (one client polling cycle), not per inbound request.
            on_cycle_advance=self._stats.serial.record_cycle_read,
            # Live pacing source: the SAME SlaveSerialConfig instance the HA
            # pacing switch mutates. The proxy reads pacing_enabled/
            # pacing_max_wait_s fresh on every request, so toggling the switch
            # takes effect with no proxy reconstruction and no restart. The
            # positional max_wait_s above is retained as a back-compat fallback;
            # the live resolver takes precedence when serial_config is present.
            serial_config=self._config.serial,
        )
        return serial_server

    def add_stats_listener(self, listener: Callable[["Ts65aSlaveStats"], None]):
        self._stats.add_listener(listener)

    async def start(self):
        """Start the downstream TS65A Modbus server on a dedicated event loop.

        Isolates downstream server I/O from the main event loop where upstream reads run.
        """
        self._server_loop = asyncio.new_event_loop()
        ready = Event()
        startup_error: list[BaseException] = []

        async def _run_server():
            try:
                if self._config.serial.enabled:
                    # Constructed here (inside the coroutine that runs on the dedicated
                    # server loop) so ModbusSerialServer's asyncio.get_running_loop()
                    # call binds to the loop that actually runs serve_forever().
                    self._serial_server = self._build_serial_server()
                    self._servers.append(self._serial_server)
                for server in self._servers:
                    await server.serve_forever(background=True)
                self._reaper.start(self._server_loop)
            except Exception as e:
                startup_error.append(e)
            finally:
                ready.set()

        def _server_thread():
            asyncio.set_event_loop(self._server_loop)
            self._server_loop.create_task(_run_server())
            self._server_loop.run_forever()

        thread = Thread(target=_server_thread, daemon=True, name="ts65a-slave-server")
        thread.start()

        signalled = await asyncio.to_thread(ready.wait, 5.0)
        if not signalled:
            raise TimeoutError("TS65A downstream server failed to start within 5 seconds")
        if startup_error:
            raise startup_error[0]

    def stop(self):
        """Stop the server and clean up the dedicated event loop."""
        # TEMPORARY DIAGNOSTIC — REMOVE BEFORE MERGE.
        self._trace_ring.stop()
        self._reaper.stop()
        for server in self._servers:
            close = getattr(server, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    logger.debug("Failed to close downstream TS65A server", exc_info=True)
        if self._server_loop is not None and self._server_loop.is_running():
            self._server_loop.call_soon_threadsafe(self._server_loop.stop)
        self._server_loop = None

    def _sync_pdu_stats(self) -> None:
        stale_age = self._pdu_helper.stale_age_seconds()
        self._stats.stale_data_age_ms = 0.0 if stale_age is None else stale_age * 1000.0
        self._stats.circuit_breaker_open = self._pdu_helper.circuit_open
        self._stats.circuit_breaker_open_count = self._pdu_helper.circuit_open_count
        self._stats.dropped_stale_request_count = self._pdu_helper.dropped_request_count
        # Only evaluate serial activity when the serial adapter is enabled.
        # serial_idle_timeout is only validated when serial is enabled, so a
        # disabled bridge may carry an unvalidated value (null/string) that would
        # raise TypeError here and break listener processing every tick.
        if self._config.serial.enabled:
            self._stats.serial.evaluate(self._config.serial_idle_timeout, time.monotonic())
        self._stats.changed()

    def _dynamic_values(self) -> tuple[float, ...]:
        return (
            self.meter_data.current_an,
            self.meter_data.current_a,
            self.meter_data.current_b,
            self.meter_data.current_c,
            self.meter_data.voltage_ln,
            self.meter_data.voltage_ln_a,
            self.meter_data.voltage_ln_b,
            self.meter_data.voltage_ln_c,
            self.meter_data.voltage_ll,
            self.meter_data.voltage_ll_a,
            self.meter_data.voltage_ll_b,
            self.meter_data.voltage_ll_c,
            self.meter_data.frequency,
            self.meter_data.power,
            self.meter_data.power_a,
            self.meter_data.power_b,
            self.meter_data.power_c,
            self.meter_data.apparent_power,
            self.meter_data.apparent_power_a,
            self.meter_data.apparent_power_b,
            self.meter_data.apparent_power_c,
            self.meter_data.reactive_power,
            self.meter_data.reactive_power_a,
            self.meter_data.reactive_power_b,
            self.meter_data.reactive_power_c,
            self.meter_data.power_factor,
            self.meter_data.power_factor_a,
            self.meter_data.power_factor_b,
            self.meter_data.power_factor_c,
            self.meter_data.wh_neg_total,
            self.meter_data.wh_neg_a,
            self.meter_data.wh_neg_b,
            self.meter_data.wh_neg_c,
            self.meter_data.wh_plus_total,
            self.meter_data.wh_plus_l1,
            self.meter_data.wh_plus_l2,
            self.meter_data.wh_plus_l3,
            self.meter_data.vah_neg_total,
            self.meter_data.vah_neg_a,
            self.meter_data.vah_neg_b,
            self.meter_data.vah_neg_c,
            self.meter_data.vah_plus_total,
            self.meter_data.vah_plus_a,
            self.meter_data.vah_plus_b,
            self.meter_data.vah_plus_c,
        )

    async def new_data(self, data: meter_data.MeterData):
        registers = self._dynamic_register_buffer
        index = 0

        # Run the data through our smoothing and grid feed-in limiter
        self.meter_data.reconfigure(
            self._config.smoothing_window_seconds,
            self._config.grid_feed_in_hard_limit,
        )
        self.meter_data.update(data)

        # now update the registers in the Modbus datastore
        values = self._dynamic_values()

        for value in values:
            hi, lo = _STRUCT_2H.unpack(_STRUCT_FLOAT32.pack(value))
            registers[index] = hi
            registers[index + 1] = lo
            index += 2

        # Write directly into the SimRuntime register array under a lock.
        # This avoids the cross-thread run_coroutine_threadsafe dependency that
        # caused starvation deadlocks when many downstream connections saturated
        # the server event loop.
        offset = self._dynamic_start_address - self._reg_start_address
        end = offset + len(registers)
        write_ok = True
        with self._reg_lock:
            if offset < 0 or end > len(self._registers):
                logger.error(
                    "Register write out of bounds: offset=%d, end=%d, array_len=%d",
                    offset,
                    end,
                    len(self._registers),
                )
                write_ok = False
            else:
                self._registers[offset:end] = registers

        # Only close the circuit if the write succeeded — prevents serving
        # stale/partial data after an internal write failure.
        if write_ok:
            self._pdu_helper.data_received(data.timestamp)
            # A fresh (smoothed) frame was published to the downstream registers.
            # Bump the serial frame-latching generation and wake any blocked serial
            # read via a non-blocking hop onto the server loop. NEVER bumped on the
            # failed-write branch.
            self._frame_generation += 1
            loop = self._server_loop
            if loop is not None and self._config.serial.enabled and self._serial_gate is not None:
                # Finding 1: publish the generation TOGETHER with an immutable
                # snapshot of the exact register image just committed, so the
                # serial proxy returns the bytes that correspond to the generation
                # it records as served (no torn/duplicate frame across this hop).
                # Listener-thread work stays non-blocking: a single tuple() copy of
                # the register list under the existing lock + an int bump + a
                # call_soon_threadsafe hop. No await, no new blocking.
                with self._reg_lock:
                    snapshot = tuple(self._registers)
                loop.call_soon_threadsafe(self._serial_gate.publish, self._frame_generation, snapshot)
        else:
            self._pdu_helper.upstream_failed()
        self._sync_pdu_stats()

    async def read_failed(self):
        self._pdu_helper.upstream_failed()
        self._sync_pdu_stats()
