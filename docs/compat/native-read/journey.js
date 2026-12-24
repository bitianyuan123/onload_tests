function attachTrace(trace) {
  const panel = document.querySelector("#trace128")
  if (!panel) return
  const numberList = s => s ? s.split(" ").map(Number) : []
  const steps = []
  const blocks = [11,4,17,9,22,5]
  for (const row of trace) {
    const previous = steps.at(-1)
    const misses = numberList(row.miss)
    const destinations = numberList(row.destination)
    const ranges = row.spans ? row.spans.split(" ").map(item => item.split(/[:+]/).map(Number)) : []
    const cells = numberList(row.selected).map(p => {
      const k = misses.indexOf(p)
      const block = blocks[Math.floor(p / 64)]
      const i = p % 64
      const dst = k >= 0 ? destinations[k] : previous.find(c => c.p === p).dst
      let compact = 0, span = ""
      if (k >= 0) {
        for (const [b,x,n] of ranges) {
          if (block !== b) continue
          if (x <= i * 584 && (i + 1) * 584 <= x + n) {
            compact += i * 584 - x
            span = x + " + " + n
            break
          }
          compact += n
        }
        if (!span) throw Error("记录缺少源区间")
      }
      return {p,block,i,dst,span,compact}
    })
    steps.push(cells)
  }
  const slider = panel.querySelector("input")
  const fmt = n => Number(n).toLocaleString("en-US")
  function show() {
    const step = +slider.value
    const row = trace[step-1]
    panel.querySelector("output").textContent = "第 " + step + " 步 / 128"
    panel.querySelector("p").textContent = "已有 " + row.length_before + " 行，补行 " + fmt(row.read_bytes) +
      " B，写回前另读旧页 " + fmt(row.write_read_bytes) + " B。写入 p=" + row.appended + " 后，源块 " +
      row.tail_block + " 有效 " + row.valid_after + " 行。"
    const body = panel.querySelector("tbody")
    body.replaceChildren()
    for (const item of steps[step-1]) {
      const {p,block,i,dst,span,compact} = item
      const tr = body.insertRow()
      tr.className = span ? "fetchrow" : "hitrow"
      for (const val of [p,span ? "补行" : "命中",span ? block : "—",span ? block*64+i : "—",
                          span ? i : "—",span || "—",span ? compact : "—",dst,dst*584]) {
        tr.insertCell().textContent = val
      }
    }
    for (const b of panel.querySelectorAll("button")) {
      b.setAttribute("aria-pressed", String(+b.value === step))
    }
  }
  slider.addEventListener("input",show)
  for (const btn of panel.querySelectorAll("button")) btn.onclick = () => {
    slider.value = btn.value
    show()
  }
  show()
}
