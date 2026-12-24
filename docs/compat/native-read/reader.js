const links = [...document.querySelectorAll("nav a.section")]
const sections = links.map(link => document.getElementById(link.hash.slice(1)))
let active
function track() {
  const current = sections.filter(section => section.getBoundingClientRect().top <= 95).pop() || sections[0]
  if (current === active) return
  active = current
  links.forEach(link => link.classList.toggle("active", link.hash === "#" + current.id))
}
addEventListener("scroll", track, {passive: true})
track()

const viewer = document.querySelector("dialog")
for (const fig of document.querySelectorAll("figure")) {
  const open = () => {
    const img = fig.querySelector("img")
    viewer.querySelector("strong").textContent = img.alt
    const copy = img.cloneNode()
    copy.width = Math.max(700, +img.getAttribute("width"))
    const pane = document.querySelector("#canvas")
    pane.replaceChildren(copy)
    viewer.showModal()
    pane.scrollTo(0, 0)
  }
  fig.querySelector("button").onclick = open
  fig.querySelector("img").onclick = open
}
viewer.querySelector("button").onclick = () => viewer.close()

const pick = document.querySelector("#step")
function update() {
  const rows = observations.filter(row => row.step === +pick.value)
  const calls = document.querySelector("#scope-calls")
  calls.replaceChildren()
  for (const row of rows) {
    for (const [name, [api, detail]] of [["vLLM",row.vllm],["SGLang",row.sglang]]) {
      const tr = calls.insertRow()
      for (const value of [name, row.tail_budget ? "1 MiB" : "关闭", api, detail]) {
        tr.insertCell().textContent = value
      }
    }
  }
  const scale = Math.max(...rows.map(row => row.payload + row.verify_bytes))
  const bars = document.querySelector("#bars")
  bars.replaceChildren()
  for (const row of rows) {
    const label = document.createElement("span")
    label.textContent = row.tail_budget ? "1 MiB 尾页" : "无尾页"
    const box = document.createElement("div")
    const bar = document.createElement("div")
    bar.className = "bar"
    for (const [name, value] of [["gather",row.payload-row.base],["old",row.base],["verify",row.verify_bytes]]) {
      const part = document.createElement("span")
      part.className = name
      part.style.width = 100*value/scale+"%"
      bar.append(part)
    }
    box.append(bar, document.createTextNode(row.calls+" 次区间调用 · "+row.sizes+" B，另取回校验 "+row.verify_bytes+" B"))
    bars.append(label,box)
  }
  document.querySelector("#detail").textContent = "两个请求合计 "+rows[0].misses+" 条缺行，新增 "+rows[0].append+" 行。条长仅比较本步的请求字节，不代表时间或物理链路流量。"
}
if (pick) {
  pick.onchange = update
  update()
}

const hs = [...document.querySelectorAll("#performance table")].find(table => table.querySelector("th").textContent === "驻留与路径")
if (hs) {
  const chart = document.createElement("div")
  chart.id = "history"
  chart.innerHTML = '<label>HS-110 · 4 请求 × 12 步　<select aria-label="比较指标"><option value="1">整批服务时间（µs）</option><option value="2">含校验生命周期（ms）</option></select></label><div class="legend"><span style="--swatch:#197f80">第 1 轮</span><span style="--swatch:#547ca4">第 2 轮</span></div><div id="pairs"></div><p>各指标独立缩放。旧版 Lab 现场结果，仅用于比较同轮数据。</p>'
  hs.parentElement.before(chart)
  const select = chart.querySelector("select")
  const target = document.querySelector("#pairs")
  function plot() {
    const series = [...hs.tBodies[0].rows].map(row => ({
      arm: row.cells[0].querySelector("code").textContent,
      values: row.cells[+select.value].textContent.replaceAll(",", "").split("/").map(Number)
    }))
    const limit = Math.max(...series.flatMap(row => row.values))
    target.replaceChildren()
    for (const {arm, values} of series) {
      const label = document.createElement("span")
      label.textContent = arm
      const bars = document.createElement("div")
      for (const [i, value] of values.entries()) {
        const bar = document.createElement("div")
        bar.className = "series" + i
        bar.style.width = (100 * value / limit) + "%"
        bars.append(bar)
      }
      const numbers = document.createElement("span")
      numbers.textContent = values.map(v=>v.toFixed(+select.value)).join(" / ")
      target.append(label,bars,numbers)
    }
  }
  select.onchange = plot
  plot()
}
