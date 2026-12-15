import unittest

from . import fill_cpu, host_cache_matrix as matrix, replay, staged_fill_probe as probe


def counters():
    return dict(fill_path="dualreg", capacity_bytes=256, registered_capacity_bytes=4096, backing_allocation_bytes=4096, cpu_copy_bytes=0, quarantined_bytes=0,
                slab_registrations=1, registered_fill_pages=2, registered_fill_bytes=128,
                registration=dict(registered_rails=1, registrations=1, unregisters=1, capacity_bytes=4096,
                                  confirmed_fills=2, confirmed_bytes=128, slot_exports=2, quarantined=False,
                                  rail_profile={"rail_0": dict(posted_wrs=2, completed_wrs=2,
                                                             posted_bytes=128, completed_bytes=128, cq_errors=0)}))


class StagedFillFieldTests(unittest.TestCase):
    def test_registered_slot_gate_rejects_missing_or_nonlocal_boundaries(self):
        sdk = dict(host_cache_registered_fills=2, host_cache_registered_bytes=128)
        probe.validate_counters(counters(), sdk, 4096)
        for key, val in (("cpu_copy_bytes", 128), ("registered_fill_bytes", 32), ("slab_registrations", 2)):
            with self.subTest(key), self.assertRaises(ValueError):
                probe.validate_counters(dict(counters(), **{key: val}), sdk, 4096)
        for key, val in (("slot_exports", 1), ("unregisters", 0), ("registered_rails", 2), ("rail_profile", {})):
            cache = counters()
            cache["registration"][key] = val
            with self.subTest(key), self.assertRaises(ValueError):
                probe.validate_counters(cache, sdk, 4096)

    def test_owner_fill_gate_requires_work_and_terminal_counters(self):
        cache = counters()
        sdk = dict(host_cache_registered_fills=2, host_cache_registered_bytes=128)
        reg = cache["registration"]
        with self.assertRaises(ValueError):
            probe.validate_counters(cache, sdk, 4096, owner_fill=True)
        reg.update(owner_fill_calls=2, owner_fill_rpc_ns=42, owner_zero_length_cqes=2,
                   owner_acquire_ns=4, owner_bind_ns=3, owner_queue_ns=2, owner_transfer_ns=4, owner_release_ns=2)
        probe.validate_counters(cache, sdk, 4096, owner_fill=True)
        for field in ("pipeline_pending", "pipeline_failures", "active_leases", "pending_prefetch"):
            with self.subTest(field), self.assertRaises(ValueError):
                probe.validate_counters(dict(cache, **{field: 1}), sdk, 4096, owner_fill=True)
        for field, value in (("owner_fill_calls", 1), ("owner_zero_length_cqes", 3), ("owner_transfer_ns", None)):
            with self.subTest(field), self.assertRaises(ValueError):
                probe.validate_counters(dict(cache, registration=dict(reg, **{field: value})), sdk, 4096,
                                        owner_fill=True)

    def test_same_policy_and_route_both_arms(self):
        spec = matrix.plan(matrix.parser().parse_args(["plan", "--routes", "staged", "--compare-fill", "demand"]))
        self.assertEqual(spec["total_scopes"], 8)
        left, right = [matrix.replay_flags(spec, v, "r1") for v in spec["variants"]]
        self.assertNotEqual(left, right)
        left[left.index("--host-cache-fill")+1] = "dualreg"
        self.assertEqual(left, right)
        self.assertEqual(right[right.index("--mode")+1], "staged")
        with self.assertRaises(ValueError):
            matrix.plan(matrix.parser().parse_args(["plan", "--compare-fill", "demand"]))

    def test_process_clock_measures_conditional_decode_on_real_cpu(self):
        flags = ["--backend", "fixture", "--device", "cpu", "--host-cache-bytes", "32768",
                 "--cache-warmup-steps", "1", "--measure-fill-cpu", "--steps", "3"]
        run = replay.execute(replay.parser(flags).parse_args(flags))
        self.assertGreater(run["replay_cpu"]["process_ns"], 0)
        for name in ("initial", "later"):
            self.assertGreater(run["data"]["cache_phases"][name]["process_onload_cpu_ns"], 0)
            self.assertGreater(run["data"]["cache_phases"][name]["main_thread_onload_cpu_ns"], 0)
        with self.assertRaisesRegex(ValueError, "CUDA DataSystem"):
            replay.execute(replay.parser(flags).parse_args(flags + ["--host-cache-fill", "dualreg"]))

    def test_registered_admission_can_coexist_with_ordinary_cold_get(self):
        c = dict(counters(), prefetch_failures=0)
        sdk = dict(host_cache_registered_fills=2, host_cache_registered_bytes=128, materialized_bytes=128,
                   read_checksum_ns=1000, host_cache_registered_checksum_ns=2000)
        later = dict(batch_layers=3, process_onload_cpu_ns=10000, main_thread_onload_cpu_ns=8000,
                     miss_batch_samples=3, miss_batch_onload_ns={"p99": 1100})
        run = dict(data=dict(host_cache=c, sdk=sdk, cache_phases={"later": later}), host_cache_fill="dualreg",
                   replay_cpu=dict(process_ns=6000, main_thread_ns=3000), host_cache_policy=dict(warmup_steps=1),
                   replay={"per_request": [{"token_ms": [2, 3, 4, 10]}]}, capacity=dict(generated_tokens=4),
                   system_page_bytes=4096)
        stats = dict(time_ns=2000, worker_starts=[1], worker_ticks=[(0, 0)], group_inode=12,
                     cpu_stat=dict(usage_usec=40, user_usec=30, system_usec=10),
                     cpu_max=["unlimited"], cpus="inherited", worker_affinities=[[2]], hz=100)
        result = matrix.fill_metrics(run, stats, dict(stats, time_ns=3000))
        self.assertEqual(result["registered_fill_bytes"], 128)
        self.assertEqual(result["steady_itl_samples"], 2)
        self.assertIsNone(result["steady_itl_p99_ms"])
        self.assertEqual(result["verified_checksum_ms"], .003)
        self.assertIsNone(result["scope_cpu"]["cgroup_throttled_ms"])

    def test_site_cpu_and_physical_port_delta(self):
        old = dict(counter_set_id="stable", b_owner_cpu_ns=100, ports={"p0": {"a_rx_bytes": 10, "b_tx_bytes": 20}})
        new = dict(counter_set_id="stable", b_owner_cpu_ns=1000100, ports={"p0": {"a_rx_bytes": 40, "b_tx_bytes": 52}})
        self.assertEqual(fill_cpu.site_delta(old, new), dict(b_owner_cpu_ms=1, ports={"p0": {"a_rx_bytes": 30, "b_tx_bytes": 32}}))
        with self.assertRaises(ValueError):
            fill_cpu.site_delta(new, old)
        with self.assertRaises(ValueError):
            fill_cpu.site_delta(old, dict(new, counter_set_id="restarted"))

    def test_scope_cpu_rejects_restarted_worker_and_reset_counter(self):
        st = dict(time_ns=2000, worker_starts=[1], worker_ticks=[(8, 7)], group_inode=12,
                  cpu_stat=dict(usage_usec=100, user_usec=70, system_usec=30, throttled_usec=0),
                  cpu_max=["max 100000"], cpus="1-2", worker_affinities=[[1, 2]], hz=100)
        now = dict(st, time_ns=100000000, worker_ticks=[(11, 9)],
                   cpu_stat=dict(usage_usec=50100, user_usec=30070, system_usec=20030, throttled_usec=0))
        sample = fill_cpu.delta(st, now)
        self.assertEqual((sample["cgroup_cpu_ms"], sample["worker_user_ms"], sample["worker_system_ms"]), (50, 30, 20))
        with self.assertRaisesRegex(ValueError, "boundary"):
            fill_cpu.delta(st, dict(now, worker_starts=[40]))
        with self.assertRaisesRegex(ValueError, "reset"):
            fill_cpu.delta(st, dict(now, worker_ticks=[(0, 0)]))
