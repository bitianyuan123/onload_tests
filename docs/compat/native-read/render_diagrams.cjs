const { chromium } = require(process.env.PLAYWRIGHT_MODULE || 'playwright')
const fs = require('node:fs')
const path = require('node:path')

async function render() {
  const browser = await chromium.launch({
    executablePath: process.env.CHROME || undefined,
    headless: true,
    args: ['--disable-dev-shm-usage', '--disable-gpu'],
  })
  try {
    const page = await browser.newPage({ viewport: { width: 1800, height: 960 }, locale: 'zh-CN', offline: true })
    await page.setContent('<html lang="zh-CN"><body></body></html>')
    await page.addScriptTag({ path: path.resolve(__dirname, '../../_shared/js/mermaid.min.js') })
    await page.evaluate(() => mermaid.initialize({
      startOnLoad: false, securityLevel: 'strict', theme: 'base',
      fontFamily: '"Noto Sans CJK SC", sans-serif',
      themeVariables: {
        fontSize: "14px",
        fontFamily: '"Noto Sans CJK SC", sans-serif', primaryColor: '#edf6fb', secondaryColor: '#f2f8f3',
        tertiaryColor: '#fbfcfe', primaryBorderColor: '#81b4ca', lineColor: '#506d83', primaryTextColor: '#17385a',
        clusterBkg: '#f6f9fa', clusterBorder: '#bfccd8', actorBkg: '#edf6fb', actorBorder: '#81b4ca',
        actorTextColor: '#17385a', noteBkgColor: '#fff6df', signalColor: '#2c586a', signalTextColor: '#264d67',
      },
      flowchart: { wrappingWidth: 360, htmlLabels: false, curve: 'linear', rankSpacing: 34, nodeSpacing: 25, padding: 9, useMaxWidth: false },
      sequence: { wrap: false, useMaxWidth: false, mirrorActors: false, actorMargin: 48, diagramMarginX: 32, diagramMarginY: 18 },
    }))
    const result = []
    for (const source of JSON.parse(fs.readFileSync(0, 'utf8'))) {
      const svg = await page.evaluate(async ({source, i}) => {
        if (source.trimStart().startsWith("sequenceDiagram")) {
          source = source.replace(/^(\s*\w+--?>>\w+: )(.+)$/gm, (_, prefix, label) => {
            const width = x => x.replace(/[^\x00-\x7F]/g, 'aa').length
            const lines = ['']
            for (const word of label.split(' ')) {
              let line = lines.at(-1)
              if (line && width(line) + width(word) > 31) lines.push(word)
              else lines[lines.length - 1] = line ? line+' '+word : word
            }
            return prefix + lines.join('<br/>')
          })
        }
        const { svg } = await mermaid.render('nativeDiagram' + i, source)
        return svg
      }, {source, i: result.length})
      result.push(svg)
    }
    process.stdout.write(JSON.stringify(result))
  } finally {
    await browser.close()
  }
}
render().catch(e => { console.error(e); process.exitCode = 1 })
