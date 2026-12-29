import json
import unittest

if __package__:
    from .prepare import plan, render, SYMBOLS
    from .report import decode, M, G
else:
    from prepare import plan, render, SYMBOLS
    from report import decode, M, G

SYMS = {s:1 for group in SYMBOLS.values() for s in group}
REG = "@registration[10, 987654, 1, 1, 1, 1, 1]: 1"


def trace(mask=G+2*M+4096, size=G, level=1, hint=0, entries=1):
    return f"""SEG_READY 31 {G}
SEG_END
{REG}
@registered[10]: 1
@token_init[987654, 1]: 1
@domains[10]: 1
@entered[10, 1]: 1
@success[10, 1]: 1
@role_calls[10, 1, 2]: 1
@mask[10, 1]: {mask}
@bytes[10, 1, {size}]: {G}
@covered[10, 1]: {G}
@leaves[10, 1, {size}, {level}, {hint}]: {entries}
"""


def remove(text, *names):
    return "\n".join(s for s in text.splitlines() if s.split("[")[0] not in names) + "\n"


def shared():
    return trace().split("@domains")[0].replace(REG, REG.replace("1, 1, 1, 1, 1]", "1, 1, 0, 1, 1]")).replace(
        "@token_init[987654, 1]", "@token_init[987654, 0]")


class Audit(unittest.TestCase):
    def test_shared_has_no_private_leaves(self):
        report = decode(shared(), G, plan(SYMS))
        self.assertEqual(report["registrations"][0]["domains"], [])
        self.assertEqual(report["evidence"], "shared_context_token")
        self.assertFalse(report["roles_seen"])
        self.assertNotIn("987654", json.dumps(report))

    def test_context_only_if_no_map_symbol(self):
        info = plan({"udma_register_seg": 1})
        self.assertNotIn("kprobe:ummu_map_pages", render(info))
        for data, evidence in ((shared(), "shared_context"), (trace(), "context_only")):
            log = data.split("@token_init")[0].replace("READY 31", "READY 1")
            self.assertEqual(decode(log, G, info)["evidence"], evidence)

    def test_empty_maps(self):
        empty = "@mask:\n@rid:\n@lt:\n@id:\n@invalid:\n@open:\n@role_calls:\n@invalid: 0\n"
        self.assertEqual(decode(shared()+empty, G)["evidence"], "shared_context_token")
        with self.assertRaises(ValueError):
            decode(shared()+"@alien:\n", G)

    def test_shapes(self):
        for mask, size, level, hint, count in (
            (G+2*M+4096, G, 1, 0, 1),
            (G+2*M+4096, 2*M, 2, 0, 512),
            (G+2*M+4096, 4096, 3, 0, 262144),
            (512*M+65536, 512*M, 2, 0, 2),
            (G+32*M+16384, G, 2, 1, 32),
            (G+32*M+2*M+4096, 32*M, 2, 1, 512),
            (512*M+2*M+65536, 2*M, 3, 1, 16384)):
            data = decode(trace(mask, size, level, hint, count), G, plan(SYMS))
            dom = data["registrations"][0]["domains"][0]
            self.assertEqual(dom["observed_leaves"][0]["entries"], count)
            self.assertEqual(dom["observed_leaves"][0]["leaf_bytes"], G // count)
            self.assertEqual(dom["role"], "remote")
            self.assertEqual(data["evidence"], "separate_leaves")

    def test_no_leaves(self):
        data = trace().split("@leaves")[0].replace("READY 31", "READY 23")
        report = decode(data, G, plan(SYMS, skip=["leaf"]))
        self.assertEqual(report["evidence"], "separate_units")
        with self.assertRaises(ValueError):
            decode(data, G, plan(SYMS))
        with self.assertRaises(ValueError):
            decode(data.replace("READY 23", "READY 31"), G)

    def test_mixed_blocks(self):
        log = trace().replace("READY 31 " + str(G), "READY 31 " + str(G+2*M))
        log = log.replace("@covered[10, 1]: " + str(G), "@covered[10, 1]: " + str(G+2*M))
        log = log.replace(REG, REG.replace("1, 1, 1, 1, 1]", "1, 1, 1, 0, 0]"))
        log = log.replace("[10, 1]: 1\n", "[10, 1]: 2\n").replace("@role_calls[10, 1, 2]: 1", "@role_calls[10, 1, 2]: 2")
        log += f"@bytes[10, 1, {2*M}]: {2*M}\n@leaves[10, 1, {2*M}, 2, 0]: 1\n"
        report = decode(log, G+2*M)
        self.assertEqual(len(report["registrations"][0]["domains"][0]["observed_leaves"]), 2)

    def test_invalid(self):
        for data in ("", trace()+"@invalid: 1", trace()+"Lost 3 events", trace()+"@open[10]: 1",
                     trace().replace("987654, 1]", "987654, 0]"), trace().replace("success", "unfinished"),
                     trace().replace("SEG_END", ""), trace(entries=2), trace(hint=1), trace(size=0),
                     trace(mask=65536+512*M), trace(level=2), trace().replace("@domains[10]: 1", "@domains[10]: 2"),
                     trace().replace("@role_calls[10, 1, 2]: 1", ""), trace().replace("@registered[10]: 1", ""),
                     trace().replace("@token_init[987654, 1]: 1",""), trace()+"@token_init[987654, 0]: 1\n",
                     trace().replace("@covered[10, 1]: " + str(G), "@covered[10, 1]: 4096"),
                     trace().replace("SEG_READY 31", "SEG_READY 30"), trace().replace("[10, 1]: 1", "[10, 1]: 2"),
                     trace()+"WARNING: helper fault", trace()+trace(), trace()+"@id[10, 42]: 1"):
            with self.subTest(data=data), self.assertRaises(ValueError):
                decode(data, G, plan(SYMS))
        with self.assertRaises(ValueError):
            decode(trace(), 2*G)
        with self.assertRaises(ValueError):
            decode(trace(), G, expected=2)

    def test_two_domains_not_capacity(self):
        text = trace().replace("@domains[10]: 1", "@domains[10]: 2")
        extra = trace().split("@entered")[1].replace("[10, 1", "[10, 2")
        text += "@entered" + extra.replace("role_calls[10, 2, 2]", "role_calls[10, 2, 1]")
        domains = decode(text, G)["registrations"][0]["domains"]
        self.assertEqual([d["role"] for d in domains], ["remote", "local"])

    def test_verified_prefix(self):
        info = plan(SYMS, prefix=True)
        self.assertNotIn("struct udma_dev", render(info))
        newreg = "@registration[10, 987654, 0, 0, 2, 1, 1]: 1"
        for log in (shared(), trace()):
            log = remove(log, "@mask", "@registration").replace("READY 31", "READY 30")
            report = decode(log+newreg, G, info)
            self.assertEqual(report["evidence"], "unknown_context")
            self.assertIsNone(report["registrations"][0]["die"])

    def test_lost_or_ambiguous_symbols(self):
        for n in (0,2):
            with self.assertRaises(ValueError):
                plan(dict(SYMS, udma_register_seg=n))
            info = plan(dict(SYMS, sva_matt_inner_map=n))
            self.assertFalse(info["features"]["roles"])
            self.assertNotIn("kprobe:ummu_sva_matt_map", render(info))
            info = plan(dict(SYMS, ummu_map_pages=n))
            self.assertFalse(info["features"]["leaf"])
            self.assertFalse(info["features"]["roles"])


if __name__ == "__main__":
    unittest.main()
