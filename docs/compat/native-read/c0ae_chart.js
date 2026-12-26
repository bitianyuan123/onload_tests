function renderC0ae(data) {
  const groups = [
    ["combo-worker", "代理 · 交错页和模式 2", "原生页 / 0", "交错页 / 2"],
    ["index-worker", "代理 · 页表", "native_rows", "indexed"],
    ["index-client", "直读 · 页表", "native_rows", "indexed"],
    ["layout-worker", "代理 · 布局", "原生页", "交错页"],
    ["layout-client", "直读 · 布局", "原生页", "交错页"],
    ["worker-events-2b", "代理 · 交错页事件", "模式 0", "模式 2"],
    ["client-events-512", "直读 · 交错页事件", "模式 0", "模式 2"],
    ["worker-events-c4", "代理 · 原生页事件", "模式 0", "模式 2"],
    ["client-events-c4-512", "直读 · 原生页事件", "模式 0", "模式 2"],
    ["planes-worker", "代理 · 目的 SGE", "连续", "双平面"],
    ["planes-client", "直读 · 目的 SGE", "连续", "双平面"]
  ]
  const box = document.createElement("div")
  box.id = "c0ae-comparison"
  box.style.cssText = "padding:14px;border-left:3px solid #128173;background:#f3f8f9;color:#183848;font-size:14px;font-variant-numeric:tabular-nums"
  box.innerHTML = '<label>实验 <select></select></label> <label>请求 × 缺行 <select></select></label> <label>每批墙钟 <select></select></label>' +
    '<p>每臂 512 步，单位 µs。按执行顺序分组，条形长度共用零点。</p>' +
    '<div style="display:grid;grid-template-columns:auto minmax(30px,1fr) auto;gap:8px;align-items:center"></div>' +
    '<p aria-live="polite"></p>'
  const [trial, shape, metric] = box.querySelectorAll("select")
  groups.forEach(([id, title]) => trial.add(new Option(title, id)))
  for (const s of ["4x64", "4x16", "4x8", "1x32", "4x1", "1x1"]) shape.add(new Option(s.replace("x","×"),s))
  for (const q of ["p50", "p99"]) metric.add(new Option(q, q + "_ns"))
  function plot() {
    const graph = box.querySelector("div")
    graph.replaceChildren()
    const pair = data.filter(r => r.group === trial.value && r.shape === shape.value)
    const peak = Math.max(...pair.map(r => +r[metric.value]))
    const changes = []
    for (const rev of ["ab","ba"]) {
      const values = ["a","b"].map(arm => +pair.find(r => r.order === rev && r.arm === arm)[metric.value])
      values.forEach((v,i) => {
        const title = document.createElement("span")
        title.textContent = rev.toUpperCase() + " · " + groups[trial.selectedIndex][2+i]
        const bar = document.createElement("div")
        bar.style.cssText = "height:14px;background:" + (i ? "#128173" : "#41669d") + ";width:" + v/peak*100 + "%"
        const label = document.createElement("span")
        label.textContent = (v/1000).toFixed(1)
        graph.append(title, bar, label)
      })
      changes.push(rev.toUpperCase()+" "+((values[1]/values[0]-1)*100).toFixed(1)+"%")
    }
    box.querySelector("[aria-live]").textContent = "候选相对基线　"+ changes.join("　")
  }
  box.addEventListener("change", plot)
  document.querySelector("#pd-c0ae-results h2").after(box)
  plot()
}
