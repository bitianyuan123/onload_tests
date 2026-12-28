"""Build the offline reader with markdown-it-py, lxml, Node.js and Playwright Chromium."""

import base64
import csv
import json
import os
import subprocess
from html import escape
from pathlib import Path

from lxml import etree, html
from markdown_it import MarkdownIt

ROOT = Path(__file__).resolve().parent
CHAPTERS = {
    "bw9-results": "电组网 BW8 结果复核",
    "bw9-design": "BW9 多设备 READ 与完成处理",
    "bw9-common": "BW9 现场执行协议",
    "bw9-electric": "电组网任务",
    "bw9-optical": "光组网任务",
    "bw8-design": "BW8 四口核验与独占 SQ",
    "bw8-ports": "逐口校准与双端归因",
    "bw8-provider": "WQE 预编码与批量门铃",
    "bw7-design": "BW7 持续小包与地址翻译",
    "bw7-kvaf": "KVAF 与 CPU 提交和完成",
    "bw5-results": "BW5 归档复核与计时边界",
    "bw6-design": "BW6 持续带宽与代理争用",
    "bw4-results": "BW4 复核与带宽差距",
    "bw5-design": "BW5 分层测量与队列优化",
    "bw5-provider": "UMDK 分流与硬件归因",
    "bw2-results": "BW2 有效吞吐复核",
    "bw4-plan": "BW4 计划优化与受限合并",
    "bw-streams": "离散 READ 与四口调度",
    "bw-kvaf-evidence": "KVAF 小包与多卡测量",
    "bw-host-evidence": "hisparse-host 原始记录复核",
    "bw-four-ports": "四条物理链路的校准",
    "bw-control": "多口 READ 与完成队列",
    "bw-review": "B089 带宽记录复核",
    "bw-topology": "拓扑、负载均衡与物理计数",
    "bw-order-audit": "链尾通知的正确性与实验",
    "pd-jetty": "单批多 Jetty 与并行提交",
    "kvaf-jetty": "KVAF 单批调度与大页证据",
    "pd-c0ae-results": "C4 双机结果与按链登记完成事件",
    "pd-bandwidth": "高并发读取与 URMA 带宽",
    "native-write-reference": "原生 WRITE 与 UMDK 实现",
    "pd-512-results": "常驻索引、长尾与 C4 布局",
    "pd-adaptive-results": "早期自适应流水",
    "pd-index": "P/D 常驻页表与切片授权",
    "pd-rows": "原生行计划与批量读取",
    "pd-extents": "请求租约与 Extent 精准读取",
    "pd-write": "首次创建确认与私有封页",
    "pd-adaptive": "单线程 decode 与自适应 READ",
    "pd-concurrency": "多请求合批与同会话并发",
    "pd-grants": "物理授权与紧凑页表",
    "pd-runtime": "P/D 请求页表与传输",
    "pd-results": "NR 现场证据与验收",
    "field": "B089 现场验证指南",
    "design": "4+1 架构视图",
    "request-128": "vLLM 的 128 步 decode",
    "pd-handoff": "P/D 交接边界与方案",
    "catalog": "请求入口、页表与副本",
    "topk": "批量 top-k 寻址",
    "decode": "多轮 decode 调用栈",
    "walkthrough": "逐行与逐步实测",
    "performance": "历史现场性能",
    "framework": "vLLM 与 SGLang",
    "metadata": "对象、快照与读租约",
    "prefix-rpc": "前缀与普通 Get",
    "directory": "Master 与 Worker",
    "transport": "布局、URMA 与 GPU",
    "write-rpc": "写入、引用与回收",
    "implementation": "组件改动与配置",
    "README": "版本与复现方法",
}
GROUPS = {
    "bw9-results": "本次交付",
    "bw8-design": "原生队列与端口校准",
    "bw7-design": "前期证据与对照",
    "pd-c0ae-results": "传输设计与验证",
    "design": "NR 历史基线",
    "catalog": "查表与调用栈",
    "walkthrough": "验证与性能",
    "framework": "源码附录",
    "README": "复现与验收",
}
APPENDIX = [
    "audit_electric_bw8.py",
    "bw9-electric.csv",
    "audit_bw5.py",
    "bw5-raw.csv",
    "bw5-summary.csv",
    "audit_bw4.py",
    "bw4-summary.csv",
    "audit_bw2.py",
    "bw4-index-cpu.csv",
    "bw4-sort-cpu.csv",
    "audit_bw.py",
    "rows-c0ae.csv",
    "plan-c0ae.csv",
    "audit_c0ae.py",
    "audit_512.py",
    "rows-512.csv",
    "plan-512.csv",
    "audit_adaptive.py",
    "adaptive-formal.csv",
    "checkout.sh",
    "run_matrix.py",
    "test_matrix.py",
    "capture_pd_snapshot.py",
    "pd-snapshot-evidence.json",
    "capture_import.py",
    "import-128.csv",
    "capture_128.py",
    "decode-128.csv",
    "capture_cpu.py",
    "capture_rows.py",
    "row-evidence.csv",
    "capture_scopes.py",
    "scope-evidence.csv",
    "audit_results.py",
    "capture_admission.py",
    "admission-evidence.csv",
    "capture_prefix.py",
    "prefix-evidence.csv",
    "decode-evidence.csv",
]


def read(name):
    return (ROOT / name).read_text(encoding="utf-8")


def render(sources):
    result = subprocess.run(
        [os.environ.get("NODE", "node"), str(ROOT / "render_diagrams.cjs")],
        check=False,
        input=json.dumps(sources),
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RuntimeError(result.stderr)
    return json.loads(result.stdout)


def comparison():
    rows = list(csv.DictReader(read("decode-evidence.csv").splitlines()))
    assert len(rows) == 64
    scopes = list(csv.DictReader(read("scope-evidence.csv").splitlines()))
    assert len(scopes) == 72

    def describe_calls(framework, step, budget):
        def matching(mode):
            return [
                (r["api"], int(r["scopes"]), int(r["refs"]))
                for r in scopes
                if r["framework"] == framework
                and r["mode"] == mode
                and int(r["step"]) == step
                and int(r["tail_budget"]) == budget
            ]

        calls = matching("worker")
        assert calls and calls == matching("client")
        assert len({api for api, _, _ in calls}) == 1
        return [
            calls[0][0],
            " + ".join(f"{n} 域 / {refs} 个引用" for _, n, refs in calls),
        ]

    fields = [
        "step",
        "tail_budget",
        "calls",
        "payload",
        "base",
        "verify_bytes",
        "misses",
        "append",
    ]
    observations = []
    for step in range(1, 9):
        sample = [r for r in rows if int(r["step"]) == step]
        assert len({r["sha256"] for r in sample}) == 1
        for budget in (0, 1 << 20):
            group = [r for r in sample if int(r["tail_budget"]) == budget]
            assert len(group) == 4 and len({tuple(r.values())[2:] for r in group}) == 1
            r = group[0]
            assert sum(map(int, r["sizes"].split("+"))) == int(r["payload"])
            observations.append(
                dict(
                    sizes=r["sizes"],
                    vllm=describe_calls("vllm", step, budget),
                    sglang=describe_calls("sglang", step, budget),
                    **{k: int(r[k]) for k in fields},
                )
            )
    options = "".join(
        f'<option value="{i}"{" selected" if i == 8 else ""}>第 {i} 步</option>'
        for i in range(1, 9)
    )
    panel = html.fromstring(f"""<div id="compare">
    <label>CPU 回放 · 读取与写后校验　<select id="step">{options}</select></label>
    <p class="legend"><span style="--swatch:#197f80">补行请求</span><span style="--swatch:#ce7930">读取旧页</span><span style="--swatch:#7965a7">写后取回校验</span></p>
    <div id="bars"></div><p id="detail" aria-live="polite"></p>
    <div class="table"><table><thead><tr><th>框架</th><th>尾页</th><th>补行 API</th><th>各次调用的私有作用域 / 对象引用</th></tr></thead>
    <tbody id="scope-calls"></tbody></table></div></div>""")
    return panel, json.dumps(observations, ensure_ascii=False).replace("<", r"\u003c")


def trace_panel():
    with (ROOT / "import-128.csv").open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert [int(r["step"]) for r in rows] == list(range(1, 129))
    assert all(int(r["read_bytes"]) == 584 * len(r["miss"].split()) for r in rows)
    btns = "".join(
        f'<button type="button" value="{i}">{i}</button>'
        for i in (1, 2, 3, 42, 43, 106, 107, 128)
    )
    element = html.fromstring(f"""<div id="trace128">
      <div class="controls">
        <label for="trace-step"><output>第 1 步 / 128</output></label>
        <input type="range" min="1" max="128" value="1" id="trace-step" aria-label="选择解码步数">
        {btns}
      </div>
      <p aria-live="polite"></p>
      <table><thead><tr><th>逻辑行 p</th><th>驻留</th><th>源块 a</th><th>源行 g</th>
      <th>页内 i</th><th>区间 x + n</th><th>紧凑 x′</th><th>槽 d</th><th>目标 y</th></tr></thead>
      <tbody></tbody></table>
      <small>单层 CPU 示例 · 7 个选择按原列排列。区间和偏移以 B 计。命中行直接沿用原槽。g、x′ 和 y 按本例块表和线性布局从记录计算。</small>
    </div>""")
    return element, json.dumps(rows, ensure_ascii=False).replace("<", r"\u003c")


def c0ae_script():
    fields = ("group", "arm", "order", "shape", "p50_ns", "p99_ns")
    rows = [{k: r[k] for k in fields} for r in csv.DictReader(read("rows-c0ae.csv").splitlines())
            if r["steps"] == "512"]
    assert len({tuple(r[k] for k in fields[:4]) for r in rows}) == len(rows) == 264
    return read("c0ae_chart.js") + "\nrenderC0ae(" + json.dumps(rows).replace("<", r"\u003c") + ")"


def rows_script():
    rows = [r for r in csv.DictReader(read("rows-512.csv").splitlines()) if r["group"].startswith("rows-index-timing-")]
    assert len({(r["group"], r["arm"], r["shape"], r["order"]) for r in rows}) == len(rows) == 48
    return read("rows_chart.js") + "\nrenderRows(" + json.dumps(rows).replace("<", r"\u003c") + ")"


def adaptive_script():
    rows = list(csv.DictReader(read("adaptive-formal.csv").splitlines()))
    assert len({(r["trial"], r["shape"], r["arm"]) for r in rows}) == len(rows) == 48
    return read("adaptive_chart.js") + "\nrenderAdaptive(" + json.dumps(rows).replace("<", r"\u003c") + ")"


def extract_chapter(page, key, samples, trace=None):
    doc = html.fromstring(page)
    section = doc.get_element_by_id(key)
    for other in doc.xpath("//article/section"):
        if other.get("id") != key:
            other.drop_tree()
    for button in section.xpath('./a[@class="next"]'):
        button.drop_tree()
    title = section.xpath("./h1")[0].text_content()
    doc.xpath("//title")[0].text = title
    doc.xpath("//header/div/strong")[0].text = "HiSparse × DataSystem"
    if key == "field":
        doc.xpath("//header/div/small")[0].text = "现场测试仅限 B089"
    nav = doc.xpath("//nav")[0]
    nav.clear()
    nav.set("aria-label", "章节")
    for heading in section.xpath("./h2"):
        link = html.Element("a", {"class": "section", "href": "#" + heading.get("id")})
        link.text = heading.text_content()
        nav.append(link)
    for name in samples:
        heading = html.Element("h2", {"id": name.replace(".", "-")})
        heading.text = name
        section.append(heading)
        code = html.Element("pre")
        code.text = read(name)
        section.append(code)
    ids = set(doc.xpath("//@id"))
    for link in doc.xpath('//a[starts-with(@href, "#")]'):
        if link.get("href")[1:] not in ids:
            link.drop_tag()
    script = doc.xpath("//body/script")[0]
    script.text = read("reader.js")
    if key == "pd-c0ae-results":
        script.text += "\n" + c0ae_script()
    if key == "pd-512-results":
        script.text += "\n" + rows_script()
    if key == "pd-adaptive-results":
        script.text += "\n" + adaptive_script()
    if trace is not None:
        script.text += "\n" + read("journey.js") + f"\nattachTrace({trace})"
    content = html.tostring(doc, encoding="unicode", doctype="<!DOCTYPE html>")
    (ROOT / (key + ".html")).write_text(content, encoding="utf-8")


def build():
    md = MarkdownIt("commonmark", {"html": False}).enable("table")
    docs = {
        k: html.fragment_fromstring(md.render(read(k + ".md")), create_parent="section")
        for k in CHAPTERS
    }
    sources = [
        code
        for node in docs.values()
        for code in node.xpath('.//code[@class="language-mermaid"]')
    ]
    # Preserve archived figure IDs when appending diagrams for a new experiment.
    additions = docs["bw7-design"].xpath('.//code[@class="language-mermaid"]')
    bw8 = docs["bw8-design"].xpath('.//code[@class="language-mermaid"]')
    bw9 = docs["bw9-design"].xpath('.//code[@class="language-mermaid"]')
    sources = [el for el in sources if el not in additions + bw8 + bw9] + additions + bw8 + bw9
    diagrams = render([el.text for el in sources])
    for index, (block, svg) in enumerate(zip(sources, diagrams, strict=True), 1):
        root = etree.fromstring(svg.encode())
        width = round(float(root.get("viewBox").split()[2]))
        height = round(float(root.get("viewBox").split()[3]))
        for rect in root.xpath(
            './/*[local-name()="g" and @class="edgeLabel"]//*[local-name()="rect"]'
        ):
            rect.set("style", "opacity:1;fill:#f3f8f7")
        root.set("width", str(width))
        root.set("height", str(height))
        heading = block.xpath("preceding::h2 | preceding::h3")[-1]
        if block in bw9:
            index = f"BW9-{bw9.index(block)+1}"
        elif block in bw8:
            index = f"BW8-{bw8.index(block)+1}"
        elif block in additions:
            index = f"BW7-{additions.index(block)+1}"
        caption = escape(f"图 {index}　" + heading.text_content(), quote=True)
        data = base64.b64encode(etree.tostring(root)).decode()
        tag = "narrow" if width < 680 else "normal"
        img = html.fromstring(f"""<figure id="figure-{index}">
          <figcaption>{caption}<button type="button">放大查看</button></figcaption>
          <div class="diagram"><img alt="{caption}" class="{tag}" width="{width}" src="data:image/svg+xml;base64,{data}"></div></figure>""")
        parent = block.getparent()
        parent.getparent().replace(parent, img)
    panel, trace = trace_panel()
    docs["request-128"].xpath('.//h3[.="公共前缀加私有后缀"]')[0].addnext(panel)
    panel, observations = comparison()
    docs["walkthrough"].xpath('.//h2[.="八步账目"]')[0].addnext(panel)
    toc, sections = [], []
    for n, (key, node) in enumerate(docs.items(), 1):
        node.set("id", key)
        if key in GROUPS:
            toc.append(f'<div class="group">{GROUPS[key]}</div>')
        toc.append(
            f'<a class="section" href="#{key}">{CHAPTERS[key]}</a><div class="sub">'
        )
        for i, heading in enumerate(node.xpath(".//h2")):
            anchor = f"{key}-{i}"
            heading.set("id", anchor)
            toc.append(f'<a href="#{anchor}">{escape(heading.text_content())}</a>')
        toc.append("</div>")
        if key == "decode":
            index = html.Element("div", {"class": "stacklinks"})
            for i, heading in enumerate(node.xpath(".//h3")):
                anchor = f"stack-{i}"
                heading.set("id", anchor)
                if (
                    "调用栈" in heading.text_content()
                    or "完成通知" in heading.text_content()
                ):
                    link = html.Element("a", {"href": f"#{anchor}"})
                    link.text = heading.text_content()
                    index.append(link)
            node.xpath("./p")[1].addnext(index)
        next_key = list(CHAPTERS)[n] if n < len(CHAPTERS) else None
        if next_key:
            next_link = html.Element("a", {"href": "#" + next_key, "class": "next"})
            next_link.text = "下一章　" + CHAPTERS[next_key] + "　→"
            node.append(next_link)
        for link in node.xpath(".//a[@href]"):
            dest = link.get("href")
            if dest in {"source-walk.html", "source-walk.md"}:
                link.drop_tag()
            elif dest == "index.html":
                link.drop_tree()
            elif dest.endswith(".md") and dest[:-3] in CHAPTERS:
                link.set("href", "#" + dest[:-3])
            elif dest in APPENDIX:
                link.set("href", "#" + dest.replace(".", "-"))
            elif not dest.startswith(("https://", "#")):
                raise ValueError(dest)
        for table in node.xpath(".//table"):
            wrap = html.Element("div", {"class": "table"})
            table.getparent().replace(table, wrap)
            wrap.append(table)
        if key == "design":
            lead = node.xpath("./p")[0]
            lead.set("class", "lead")
        if key == "README":
            summary = html.Element("div", {"class": "summary"})
            a, b = node.xpath("./p")[1:3]
            a.addprevious(summary)
            summary.extend([a, b])
        sections.append(
            html.tostring(node, encoding="unicode").replace("<p> · <a", "<p><a")
        )
    toc.append('<a class="section" href="#scripts">复现脚本与样本</a>')
    sections.append(
        '<section id="scripts"><h1>复现脚本与样本</h1><p>以下内容随本文嵌入，执行时请使用对应检出目录。</p>'
    )
    for name in APPENDIX:
        sections.append(
            f'<h2 id="{name.replace(".", "-")}">{name}</h2><pre><code>{escape(read(name))}</code></pre>'
        )
    sections.append("</section>")
    page = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>HiSparse · P/D 请求页表、原生 READ 与现场证据</title>
<style>{read("reader.css")}</style></head>
<body><header><div><small>DataSystem 原生 READ　 /　 B089 与主线</small>
<strong>HiSparse · 一次请求的 128 步 decode 与 P/D 交接</strong></div></header>
<main><nav aria-label="章节">{"".join(toc)}</nav><article>{"".join(sections)}</article></main>
<dialog aria-label="放大示意图"><div><strong></strong><button type="button">关闭</button></div><div id="canvas"></div></dialog>
<script>const observations = {observations}
{read("reader.js")}
{read("journey.js")}
attachTrace({trace})
{adaptive_script()}
{rows_script()}
{c0ae_script()}
</script></body></html>"""
    doc = html.fromstring(page)
    ids = doc.xpath("//@id")
    assert len(set(ids)) == len(ids)
    assert not {x[1:] for x in doc.xpath("//@href") if x.startswith("#")} - set(ids)
    assert not doc.xpath('//*[@src and not(starts-with(@src,"data:"))]')
    (ROOT / "index.html").write_text(page, encoding="utf-8")
    for key in ("bw9-results", "bw9-design", "bw9-common", "bw9-electric", "bw9-optical", "bw8-design", "bw8-ports", "bw8-provider", "bw7-design", "bw7-kvaf", "bw5-results", "bw6-design", "bw4-results", "bw5-design", "bw5-provider", "bw2-results", "bw4-plan", "bw-streams", "bw-kvaf-evidence", "bw-host-evidence", "bw-four-ports", "bw-control", "bw-review", "bw-topology", "bw-order-audit", "pd-jetty", "kvaf-jetty", "pd-c0ae-results", "pd-bandwidth", "native-write-reference", "pd-512-results", "pd-adaptive-results", "pd-index", "pd-rows", "pd-extents", "pd-write", "pd-adaptive", "pd-concurrency", "pd-grants", "pd-runtime", "pd-results", "field"):
        samples = ["adaptive-formal.csv", "audit_adaptive.py"] if key == "pd-adaptive-results" else []
        if key == "bw9-results":
            samples = ["audit_electric_bw8.py", "bw9-electric.csv"]
        if key == "bw7-kvaf":
            samples = ["bw5-raw.csv"]
        if key == "bw5-results":
            samples = ["audit_bw5.py", "bw5-raw.csv", "bw5-summary.csv"]
        if key == "bw4-results":
            samples = ["audit_bw4.py", "bw4-summary.csv"]
        if key == "bw2-results":
            samples = ["audit_bw2.py"]
        if key == "bw4-plan":
            samples = ["bw4-index-cpu.csv", "bw4-sort-cpu.csv"]
        if key == "pd-c0ae-results":
            samples = ["rows-c0ae.csv", "audit_c0ae.py", "plan-c0ae.csv"]
        if key == "pd-512-results":
            samples = ["rows-512.csv", "audit_512.py", "plan-512.csv"]
        extract_chapter(page, key, samples)
    extract_chapter(
        page, "pd-handoff", ["capture_pd_snapshot.py", "pd-snapshot-evidence.json"]
    )
    extract_chapter(
        page,
        "request-128",
        [
            "capture_import.py",
            "import-128.csv",
            "capture_128.py",
            "decode-128.csv",
            "capture_cpu.py",
            "capture_prefix.py",
        ],
        trace=trace,
    )
    print(
        f"{len(docs)} chapters, {len(diagrams)} diagrams, {len(doc.xpath('//table'))} tables"
    )


if __name__ == "__main__":
    build()
