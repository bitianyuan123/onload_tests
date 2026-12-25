function renderAdaptive(data) {
  const chart = document.createElement("div")
  chart.id = "adaptive-comparison"
  chart.style.cssText = "padding:1em;border:1px solid #d1e4e3;border-radius:6px;font-size:14px"
  chart.innerHTML = '<label>请求 × 缺行 <select></select></label>　<label>每批 µs <select></select></label>' +
    '<p>绿色为正序，蓝色为反序。每组 512 个样本，横轴随所选指标缩放。</p>' +
    '<div style="display:grid;align-items:center;grid-template-columns:auto 1fr auto;gap:12px;font-variant-numeric:tabular-nums"></div>' +
    '<p aria-live="polite"></p>'
  const [shape, metric] = chart.querySelectorAll("select")
  for (const value of ["4x64", "4x16", "4x8", "1x32", "4x1", "1x1"]) {
    shape.add(new Option(value.replace("x", "×"), value))
  }
  const fields = {
    wall_p50_us: "wall p50", wall_p95_us: "wall p95", wall_p99_us: "wall p99", wall_max_us: "wall max",
    cpu_p50_us: "D CPU p50", sdk_native_p50_us: "原生调用 p50", post_p50_us: "post p50", wait_p50_us: "wait p50"
  }
  for (const [key, name] of Object.entries(fields)) metric.add(new Option(name, key))
  function plot() {
    const rows = data.filter(r => r.shape === shape.value)
    const limit = Math.max(...rows.map(r => Number(r[metric.value])))
    const target = chart.querySelector("div")
    target.replaceChildren()
    const series = {}
    for (const arm of ["legacy", "grouped", "deep", "auto"]) {
      const values = ["formal512-01", "formal512-02"].map(
        order => Number(rows.find(r => r.arm === arm && r.trial === order)[metric.value]))
      series[arm] = values
      const label = document.createElement("span")
      label.textContent = arm
      const bars = document.createElement("div")
      const numbers = document.createElement("span")
      numbers.style.cssText = "white-space:pre;text-align:right;line-height:1.25;font-size:12px"
      numbers.textContent = values.map(n => n.toFixed(1)).join("\n")
      values.forEach((n, i) => {
        const bar = document.createElement("div")
        bar.className = "series" + i
        bar.style.width = (100 * n / limit) + "%"
        bars.append(bar)
      })
      target.append(label, bars, numbers)
    }
    const diffs = series.auto.map((n, i) => (100 * (n / series.legacy[i] - 1)).toFixed(1) + "%")
    chart.lastChild.textContent = "每批 " + Number(rows[0].bytes).toLocaleString("en-US") +
      " B。auto 相对 legacy 的 " + fields[metric.value] + " 变化为 " + diffs.join(" / ") + "。"
  }
  shape.onchange = metric.onchange = plot
  document.querySelector("#pd-adaptive-results table").parentElement.before(chart)
  plot()
}
