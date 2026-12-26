function renderRows(data) {
  const panel = document.createElement("div")
  panel.id = "rows-comparison"
  panel.style.cssText = "padding:14px;border-left:3px solid #1a8277;background:#f2f8f7;color:#143d3e;font-size:14px"
  panel.innerHTML = '<label>请求 × 缺行 <select></select></label>　<label>指标 <select></select></label>' +
    '<p>每臂 512 步。上条为 AB，下条为 BA。每批 µs，越短越好。</p>' +
    '<div style="display:grid;align-items:center;grid-template-columns:auto minmax(42px,1fr) auto;gap:10px;font-variant-numeric:tabular-nums"></div>' +
    '<p aria-live="polite"></p>'
  const [shape, metric] = panel.querySelectorAll("select")
  for (const k of ["4x64","4x16","4x8","1x32","4x1","1x1"]) shape.add(new Option(k.replace("x","×"),k))
  for (const k of ["p50","p95","p99","cpu_p50"]) metric.add(new Option(k === "cpu_p50" ? "D 进程 CPU p50" : "wall " + k,k + "_ns"))
  function plot() {
    const group = data.filter(r => r.shape === shape.value)
    const max = Math.max(...group.map(r => Number(r[metric.value])))
    const graph = panel.querySelector("div")
    graph.replaceChildren()
    const changes = []
    for (const route of ["worker","client"]) {
      const values = {}
      for (const arm of ["native_rows","indexed"]) {
        const items = ["ab","ba"].map(order => Number(group.find(
          r => r.group.endsWith(route) && r.order === order && r.arm === arm)[metric.value]))
        values[arm] = items
        const title = document.createElement("span")
        title.style.whiteSpace = "pre"
        title.textContent = (route === "worker" ? "A 代理" : "D 直读") + "\n" + arm
        const bars = document.createElement("div")
        const text = document.createElement("span")
        text.style.cssText = "white-space:pre;text-align:right;line-height:20px"
        text.textContent = items.map(v => (v/1000).toFixed(1)).join("\n")
        items.forEach((v,i) => {
          const bar = document.createElement("div")
          bar.style.cssText = "height:14px;margin:5px 0;width:" + v / max * 100 + "%;background:" + (i ? "#41669d" : "#128173")
          bars.append(bar)
        })
        graph.append(title,bars,text)
      }
      const deltas = values.indexed.map((v,i) => (100 * (v / values.native_rows[i] - 1)).toFixed(1) + "%")
      changes.push((route === "worker" ? "代理 " : "直读 ") + deltas.join(" / "))
    }
    panel.querySelector("[aria-live]").textContent = "开启常驻索引的变化　" + changes.join("　")
  }
  panel.addEventListener("change", plot)
  document.querySelector("#pd-512-results h2").after(panel)
  plot()
}
