"""Build the offline source reader from pinned git objects and local CPU fixtures."""

import base64
import csv
import hashlib
import json
import os
import re
import subprocess
from functools import lru_cache
from html import escape
from pathlib import Path

from lxml import etree, html
from markdown_it import MarkdownIt
from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import get_lexer_by_name

from build_book import ROOT, read, render

WORK = Path(os.environ.get("HISPARSE_SOURCE_WORKSPACE", ROOT.parents[3]))
REPOS = {
    "V": ("vllm", "vllm", "2aa0802ddf40ea3012a9863095dcdfa3c8cea907"),
    "O": ("onload_tests", "onload_tests", "93a38cbe3195f072225a81dc834e054d490c72aa"),
    "B": ("ds-b089", "yuanrong-datasystem", "2833f598de7e4de6fceca2dea36b7fc487af9259"),
    "M": (
        "ds-mainline",
        "yuanrong-datasystem",
        "27b504399e37dd788a9b580ed12797e9794f0af2",
    ),
}
PARTS = [
    "intro",
    "framework",
    "admission",
    "gpu",
    "rows",
    "adapter",
    "ds",
    "rpc",
    "finish",
]
ID = [
    "handles",
    "framework",
    "admission",
    "gpu",
    "rows",
    "adapter",
    "sdk",
    "rpc",
    "write",
    "evidence",
]
MARKER = re.compile(r"^\{\{src ([VOBMT]) ([\w./-]+) (\d+)-(\d+)\}\}$", re.MULTILINE)
FORMAT = HtmlFormatter(nowrap=True, style="friendly")
LEXERS = {
    ".py": "python",
    ".cpp": "cpp",
    ".cu": "cuda",
    ".h": "cpp",
    ".proto": "protobuf",
}
CODE = {}


@lru_cache(None)
def source(tag, path):
    if tag == "T":
        assert path in {"capture_import.py", "capture_chain.py"}
        raw = read(path)
    else:
        root, _, revision = REPOS[tag]
        raw = subprocess.check_output(
            ["git", "-C", str(WORK / root), "show", revision + ":" + path]
        ).decode("utf-8")
        assert raw == (WORK / root / path).read_text(), (
            f"checkout differs from {revision}: {path}"
        )
    CODE[f"{tag}/{path}"] = raw
    return raw.splitlines()


def excerpt(match):
    tag, path, lo, hi = match.groups()
    lines = source(tag, path)
    start, end = int(lo), int(hi)
    assert 1 <= start <= end <= len(lines), match[0]
    value = "\n".join(lines[start - 1 : end])
    assert value.strip()
    title = f"{path} · L{start}–{end}"
    if tag == "T":
        label, url = "本次回放", ""
    else:
        folder, remote, sha = REPOS[tag]
        label = folder + " · " + sha[:12]
        url = f"https://github.com/bitianyuan123/{remote}/blob/{sha}/{path}#L{lo}-L{hi}"
    return (
        tag + "/" + path,
        start,
        end,
        value,
        LEXERS[Path(path).suffix],
        title,
        label,
        url,
    )


def card(index, entry):
    key, lo, hi, raw, lang, title, label, url = entry
    link = (
        f'<a href="{url}" target="_blank" rel="noopener">{title}</a>' if url else title
    )
    button = '<button class="open" type="button">完整文件</button>'
    head = f"<header><div><small>{label}</small><br>{link}</div>{button}</header>"
    lexer = get_lexer_by_name(lang, stripnl=False, ensurenl=False)
    output = highlight(raw + "\n", lexer, FORMAT).removesuffix("\n").split("\n")
    assert len(output) == hi - lo + 1, (key, lo, hi, len(output))
    body = "\n".join(
        f'<span class="ln" data-n="{j}">{line}</span>'
        for j, line in enumerate(output, lo)
    )
    node = html.fromstring(
        f'<section class="snippet" id="src-{index}" data-key="{key}" data-lo="{lo}" data-hi="{hi}">{head}<pre class="code"><code>{body}</code></pre></section>'
    )
    assert node.xpath(".//code")[0].text_content() == raw, (key, lo, hi)
    return node


def diagrams(doc):
    blocks = doc.xpath('.//code[@class="language-mermaid"]')
    for i, (block, svg) in enumerate(
        zip(blocks, render([el.text for el in blocks]), strict=True), 1
    ):
        root = etree.fromstring(svg.encode())
        w, h = [round(float(v)) for v in root.get("viewBox").split()[2:]]
        root.set("width", str(w))
        root.set("height", str(h))
        for rect in root.xpath(
            './/*[local-name()="g" and @class="edgeLabel"]//*[local-name()="rect"]'
        ):
            rect.set("style", "opacity:1;fill:#f3f8f7")
        encoded = base64.b64encode(etree.tostring(root)).decode()
        name = escape(block.xpath("preceding::h3")[-1].text_content())
        figure = html.fromstring(
            f'<figure><figcaption>图 {i}　{name}<button type="button" class="zoom">放大</button></figcaption><div class="wide"><img width="{w}" height="{h}" alt="{name}" src="data:image/svg+xml;base64,{encoded}"></div></figure>'
        )
        pre = block.getparent()
        pre.getparent().replace(pre, figure)


def evidence():
    data = json.loads(read("source-instance.json"))
    assert data["PrefixPage"]["key"] == data["manifest"]["page"]
    assert data["offset"] == 584 and data["hot_slot"] == 65
    assert data["scheduler_match_calls"] == {"size": 1, "size_keys": 3, "get": 1}
    assert data["worker_load_calls"] == {
        "size": 4,
        "size_keys": 12,
        "read": 1,
        "payload": 1536,
        "get": 1,
        "inc": 3,
    }
    rows = list(csv.DictReader(read("import-128.csv").splitlines()))
    assert len(rows) == 128 and all(r["step"] == str(i) for i, r in enumerate(rows, 1))
    assert [
        sum(int(r[k]) for r in rows)
        for k in ("calls", "read_bytes", "write_read_bytes", "manifest_lookups")
    ] == [127, 151256, 4709376, 0]
    assert sum(len(r["miss"].split()) for r in rows) == 259
    return rows


def build():
    rows = evidence()
    md = "\n\n".join(read(f"source-parts/{k}-source.part.md").strip() for k in PARTS)
    data = json.loads(read("source-instance.json"))
    gather = data.pop("first_gather")
    assert "hisparse.py:2226 HiSparseStore.acquire_scoped_sparse_reads" in gather
    assert gather.count("bridge.py:481 PageTransfer._copy_read") == 3
    admission = {k: data.pop(k) for k in ("scheduler_match", "worker_load")}
    md = md.replace("{{first_gather}}", "```text\n" + "\n".join(gather) + "\n```")
    for marker, value in (
        ("{{observation}}", data),
        ("{{admission_trace}}", admission),
    ):
        md = md.replace(
            marker,
            "```json\n" + json.dumps(value, ensure_ascii=False, indent=2) + "\n```",
        )
    md += "\n\n### 源码版本和复核方法\n\n"
    for folder, remote, sha in REPOS.values():
        md += f"- [{folder} · {sha}](https://github.com/bitianyuan123/{remote}/tree/{sha})\n"
    md += "\n基准为 vLLM 共同祖先 `9d96fcd5760a`。测试替身来自 hisparse-lab `73a1a4836210`。示例中缺行数从行对计算，字节数从实际提交给模拟端点的区间求和。代码与位置按各章标注的固定提交读取。回放脚本单独标注，属于本次验证材料。\n"
    entries = [excerpt(m) for m in MARKER.finditer(md)]

    def to_md(m):
        _, _, _, raw, lang, title, label, url = excerpt(m)
        link = f"[{title}]({url})" if url else title
        return f"**{label}** · {link}\n\n```{lang}\n{raw}\n```"

    text = MARKER.sub(to_md, md)
    assert not re.search(r"^\{\{", text, re.MULTILINE)
    (ROOT / "source-walk.md").write_text(text)
    slots = iter(range(len(entries)))
    body = MARKER.sub(lambda m: f"SOURCEBLOCK{next(slots)}", md)
    doc = html.fragment_fromstring(
        MarkdownIt("commonmark", {"html": False}).enable("table").render(body),
        create_parent="main",
    )
    nodes = doc.xpath('.//p[starts-with(text(),"SOURCEBLOCK")]')
    assert len(nodes) == len(entries)
    for i, (p, entry) in enumerate(zip(nodes, entries, strict=True)):
        assert p.text == f"SOURCEBLOCK{i}"
        p.getparent().replace(p, card(i, entry))
    diagrams(doc)
    nav, count, sub = [], 0, 0
    for h in doc.xpath(".//h2 | .//h3"):
        major = h.tag == "h2"
        if major:
            count += 1
            sub = 0
        else:
            sub += 1
        name = ID[count - 1] + ("" if major else f"-{sub}")
        h.set("id", name)
        item = f'<a class="{h.tag}" href="#{name}">{escape(h.text_content())}</a>'
        nav.append(item)
    assert count == len(ID)
    for table in doc.xpath(".//table"):
        wrapper = html.Element("div", {"class": "wide"})
        table.getparent().replace(table, wrapper)
        wrapper.append(table)
    doc.get_element_by_id("evidence").addnext(
        html.fromstring(read("source-parts/steps.html"))
    )
    doc.xpath("./p")[0].addnext(html.fromstring(read("source-parts/jumps.html")))
    doc.xpath("./h1")[0].addprevious(
        html.fromstring(
            f'<small class="label">原生 READ　 /　{len(CODE)} 份文件　 /　{len(entries)} 段源码　 /　128 步 CPU 回放</small>'
        )
    )
    raw_json = json.dumps([CODE, rows], ensure_ascii=False).replace("<", r"\u003c")
    result = read("source-parts/reader.html").replace(
        "@@STYLE@@", FORMAT.get_style_defs(".code")
    )
    result = (
        result.replace("@@NAV@@", "".join(nav))
        .replace("@@MAIN@@", html.tostring(doc, encoding="unicode"))
        .replace("@@DATA@@", raw_json)
    )
    assert not re.search(r"@@[A-Z]+@@", result)
    (ROOT / "source-walk.html").write_text(result)
    with (ROOT / "source-slices.csv").open("w") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["id", "source", "first", "last", "slice_sha256", "permalink"])
        for i, (key, lo, hi, raw, _, _, _, url) in enumerate(entries):
            writer.writerow(
                [f"src-{i}", key, lo, hi, hashlib.sha256(raw.encode()).hexdigest(), url]
            )
    print(
        f"{len(CODE)} files, {len(entries)} verified slices, {len(rows)} steps, {len(result.encode())} B"
    )


if __name__ == "__main__":
    build()
