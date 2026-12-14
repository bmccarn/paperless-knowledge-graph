/**
 * The archive map's desktop performance gate, run against the synthetic service at 1440 x 900 and scale 1: every match
 * loaded at full density, each distinct path drawn and painted, lines picked, and redraws per second while panning and
 * zooming for five seconds each.
 *
 * The thresholds apply with UI_PERF_GATE=1 on the reference desktop; UI_PERF_GPU=1 launches Chromium on the hardware GPU.
 * Without them (CI) the gate checks the draw and reports the timings.
 */
import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import path from 'node:path';
import { chromium } from 'playwright';

export async function runGate({ base, artifacts, errors, archive, relationships, mentions, url, loaded, fixture, file }) {
  const gate = process.env.UI_PERF_GATE === '1';
  const gpu = process.env.UI_PERF_GPU === '1';
  const paths = relationships + mentions;
  const perf = await chromium.launch(gpu ? { channel: 'chromium', args: ['--enable-gpu', '--ignore-gpu-blocklist', '--use-gl=angle', '--use-angle=gl-egl'] } : {});
  const post = (route, body) => fetch(`${base}/api${route}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
  try {
    assert.deepEqual(await (await post('/_fixture/archive', { name: archive })).json(), { archive, relationships, mentions });
    const context = await perf.newContext({ viewport: { width: 1440, height: 900 }, deviceScaleFactor: 1 });
    const p = await context.newPage();
    p.setDefaultTimeout(60000);
    p.on('pageerror', error => errors.push(error.message));
    await p.addInitScript(() => {
      window.__record = true;
      window.__redraws = 0;
      // Frames drawn at a camera other than the previous frame's: a gesture counts only frames that moved.
      window.__moved = 0;
      let last = '';
      const frame = window.__overviewFrame = { segments: [] };
      const { clearRect, stroke } = CanvasRenderingContext2D.prototype;
      const { moveTo, lineTo } = Path2D.prototype;
      Path2D.prototype.moveTo = function (x, y) { if (window.__record) (this.ops ??= []).push([x, y]); return moveTo.call(this, x, y); };
      Path2D.prototype.lineTo = function (x, y) { if (window.__record) (this.ops ??= []).push([x, y, true]); return lineTo.call(this, x, y); };
      CanvasRenderingContext2D.prototype.clearRect = function (...args) {
        if (this.canvas.isConnected && this.canvas.width > 600) {
          window.__redraws++;
          // d3-zoom keeps the camera on the canvas; a frame is drawn for the camera it starts with.
          const camera = this.canvas.__zoom;
          const at = camera ? `${camera.k.toFixed(5)},${camera.x.toFixed(2)},${camera.y.toFixed(2)}` : '';
          if (at !== last) { window.__moved++; last = at; }
          if (window.__record) frame.segments = [];
        }
        return clearRect.apply(this, args);
      };
      CanvasRenderingContext2D.prototype.stroke = function (path, ...rest) {
        if (window.__record && this.canvas.isConnected && path instanceof Path2D && path.ops) {
          const m = this.getTransform();
          path.ops.forEach((op, index) => {
            if (!op[2] || !index) return;
            const [a, b] = [path.ops[index - 1], op].map(([x, y]) => [x * m.a + m.e, y * m.d + m.f]);
            frame.segments.push([a, b]);
          });
        }
        return path === undefined ? stroke.call(this) : stroke.call(this, path, ...rest);
      };
    });
    const bytes = [];
    p.on('response', async response => {
      if (/\/api\/graph\/(relationships|mentions)\?/.test(response.url())) bytes.push((await response.body()).length);
    });
    const start = Date.now();
    await p.goto(`${base}${url}`);
    await p.getByRole('button', { name: 'Show every match' }).click();
    for (const text of loaded) await p.getByRole('status').filter({ hasText: text }).waitFor();
    // Layer nodes join after the first fit, so the view fits again to hold every path.
    await p.getByRole('button', { name: 'Fit view' }).click();
    await p.waitForFunction(count => window.__overviewFrame.segments.length >= count, paths);
    const loadMs = Date.now() - start;
    await p.waitForTimeout(800);
    // Draw verification: one completed frame at the fit view strokes a segment for each distinct path.
    const segments = await p.evaluate(() => {
      const key = ([[ax, ay], [bx, by]]) => [ax, ay, bx, by].map(value => value.toFixed(1)).join(',');
      return { count: window.__overviewFrame.segments.length, distinct: new Set(window.__overviewFrame.segments.map(key)).size, sample: window.__overviewFrame.segments.filter((_, at) => at % 997 === 0) };
    });
    assert.equal(segments.distinct, paths, `${segments.distinct} distinct segments of ${segments.count} drawn`);
    // Representative pixels: the midpoint of sampled segments differs from the background.
    const painted = await p.evaluate(sample => {
      const canvas = [...document.querySelectorAll('canvas')].find(element => element.width > 600);
      const context = canvas.getContext('2d');
      const background = context.getImageData(2, 2, 1, 1).data.join();
      return sample.filter(([[ax, ay], [bx, by]]) => {
        const x = Math.round((ax + bx) / 2), y = Math.round((ay + by) / 2);
        const pixels = context.getImageData(x - 1, y - 1, 3, 3).data;
        for (let at = 0; at < pixels.length; at += 4) if ([pixels[at], pixels[at + 1], pixels[at + 2], pixels[at + 3]].join() !== background) return true;
        return false;
      }).length;
    }, segments.sample);
    assert.equal(painted, segments.sample.length, `${painted} of ${segments.sample.length} sampled segment midpoints are painted`);
    // Picking: a click on a sampled segment opens a pair that the fixture joins with exactly one relationship, or one mention.
    const canvasBox = await p.getByRole('img', { name: /^Map of the archive:/ }).boundingBox();
    let picked = 0;
    for (const [[ax, ay], [bx, by]] of segments.sample.filter(([[ax, ay], [bx, by]]) => Math.hypot(bx - ax, by - ay) > 40).slice(0, 4)) {
      await p.mouse.click(canvasBox.x + (ax + bx) / 2, canvasBox.y + (ay + by) / 2);
      const inspector = p.getByRole('region', { name: /^Inspector: (relationships|mention)$/ });
      if (!(await inspector.isVisible().catch(() => false))) { await p.waitForTimeout(300); if (!(await inspector.isVisible())) continue; }
      const selection = new URL(p.url()).searchParams.get('sel');
      if (selection.startsWith('pair:')) {
        const ends = selection.slice(5).split('~');
        const check = await (await fetch(`${base}/api/graph/relationships?${new URLSearchParams({ entity: ends[0], neighbor: ends[1], limit: '5' })}`)).json();
        assert.equal(check.total, 1, `the picked line ${ends.join(' - ')} is one fixture relationship`);
        await inspector.getByText('1 relationship matches the filters.', { exact: false }).waitFor();
      } else {
        assert.match(selection, /^men:\d+~/);
        await inspector.getByRole('list', { name: 'Entities this document mentions' }).waitFor();
      }
      picked++;
      await inspector.getByRole('button', { name: 'Clear selection' }).click();
      await p.waitForTimeout(300);
    }
    assert.ok(picked >= 2, `${picked} picked lines match the fixture`);
    // Redraws per second while panning, then while zooming, for five seconds each, without the recorder.
    await p.evaluate(() => { window.__record = false; });
    const gesture = kind => p.evaluate(kind => new Promise(resolve => {
      const canvas = [...document.querySelectorAll('canvas')].find(element => element.width > 600);
      const { left, top, width, height } = canvas.getBoundingClientRect();
      const cx = left + width / 2, cy = top + height / 2;
      const at = (x, y) => ({ clientX: x, clientY: y, screenX: x, screenY: y, view: window, bubbles: true, cancelable: true, button: 0 });
      const start = performance.now(), first = window.__redraws, moved = window.__moved;
      if (kind === 'pan') canvas.dispatchEvent(new MouseEvent('mousedown', at(cx, cy)));
      let step = 0;
      const tick = now => {
        step++;
        if (kind === 'pan') window.dispatchEvent(new MouseEvent('mousemove', at(cx + 200 * Math.sin(step / 20), cy + 120 * Math.cos(step / 20))));
        else canvas.dispatchEvent(new WheelEvent('wheel', { ...at(cx, cy), deltaY: Math.floor(step / 30) % 2 ? 40 : -40 }));
        if (now - start < 5000) return requestAnimationFrame(tick);
        if (kind === 'pan') window.dispatchEvent(new MouseEvent('mouseup', at(cx, cy)));
        resolve({ redraws: window.__redraws - first, moved: window.__moved - moved, ms: now - start });
      };
      requestAnimationFrame(tick);
    }), kind);
    const rates = {};
    for (const kind of ['pan', 'zoom']) {
      await p.getByRole('button', { name: 'Fit view' }).click();
      await p.waitForTimeout(800);
      const { moved, ms } = await gesture(kind);
      // Only frames at a new camera position count; a redraw without movement does not.
      rates[kind] = Math.round(moved * 10000 / ms) / 10;
    }
    // After gestures the final, fitted frame must still contain every native segment.
    await p.evaluate(() => { window.__record = true; window.__overviewFrame.segments = []; });
    await p.getByRole('button', { name: 'Fit view' }).click();
    await p.waitForFunction(count => window.__overviewFrame.segments.length >= count, paths);
    await p.waitForTimeout(600);
    const restored = await p.evaluate(() => new Set(window.__overviewFrame.segments.map(segment => segment.flat().map(n => n.toFixed(1)).join(','))).size);
    assert.equal(restored, paths, 'the settled map redraws all distinct lines after a gesture');
    await p.screenshot({ path: path.join(artifacts, `${archive}-fit.png`) });
    const renderer = await p.evaluate(() => {
      const gl = document.createElement('canvas').getContext('webgl');
      const info = gl?.getExtension('WEBGL_debug_renderer_info');
      return info ? gl.getParameter(info.UNMASKED_RENDERER_WEBGL) : 'unknown';
    });
    const report = { fixture, viewport: '1440x900', deviceScaleFactor: 1,
      browser: `Chromium ${perf.version()}`, renderer, loadMs, pages: bytes.length, pageBytes: bytes, totalBytes: bytes.reduce((sum, value) => sum + value, 0),
      maxPageBytes: Math.max(...bytes), segments: segments.distinct, painted: `${painted}/${segments.sample.length}`, picked, redrawsPerSecond: rates };
    console.log(`overview gate (${archive}): ${JSON.stringify(report)}`);
    await writeFile(path.join(artifacts, file), `${JSON.stringify(report, null, 2)}\n`);
    if (gate) {
      assert.ok(loadMs <= 10000, `full-density load ${loadMs} ms`);
      assert.ok(report.maxPageBytes <= 1.5e6, `largest page ${report.maxPageBytes} bytes`);
      assert.ok(rates.pan >= 30 && rates.zoom >= 30, `redraws per second: pan ${rates.pan}, zoom ${rates.zoom}`);
    }
    await context.close();
  } finally {
    await post('/_fixture/archive', { name: 'default' }).catch(() => {});
    await perf.close();
  }
}
