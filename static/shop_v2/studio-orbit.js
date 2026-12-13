/* Discrete turntable for the Audi example only. Customer photos never enter this module. */
(function (win) {
  'use strict';
  // Each sheet contains full camera views in vertical order. Ellipses are measured in
  // sheet pixels [centre x, centre y, horizontal radius, vertical radius, tilt in degrees],
  // screen left to right. The straight-on poses have no visible rim faces.
  const views = [
    null, // Studio's high-resolution starting photo with its own wheel adjustments.
    ['front-rechts', 0, 'Vorne rechts', [178,368,54,66,0], [674,373,60,67,0]],
    ['front-rechts', 1, 'Vorne rechts', [170,905,25,67,0], [426,919,32,74,1]],
    ['front-rechts', 2, 'Frontansicht'],
    ['front-links', 0, 'Vorne links', [532,378,40,77,0], [832,370,30,67,0]],
    ['front-links', 1, 'Vorne links', [343,910,62,71,0], [828,905,51,66,0]],
    ['front-links', 2, 'Linke Seite', [213,1443,65,68,0], [779,1443,65,68,0]],
    ['heck-links', 1, 'Hinten links', [191,1103,65,80,0], [803,1104,74,84,0]],
    ['heck-links', 0, 'Hinten links', [288,448,17,82,0], [471,466,24,95,1]],
    ['heck-rechts', 2, 'Heckansicht'],
    ['heck-rechts', 1, 'Hinten rechts', [574,926,24,76,-1], [750,915,17,64,0]],
    ['heck-rechts', 0, 'Hinten rechts', [365,389,62,74,0], [840,383,52,68,0]],
  ];
  const wrap = index => (index % views.length + views.length) % views.length;

  function mount({redraw, canTurn, loadImage}) {
    const $ = id => win.document.getElementById(id);
    const canvas = $('ws-canvas'), stage = $('ws-stage'), controls = $('ws-orbit');
    const adjustment = $('ws-adjust-panel'), feedback = $('ws-turn-error');
    const label = canvas.getAttribute('aria-label');
    const images = new Map();
    let frame = null, current = 0, target = 0, version = 0;
    let drag = null, suppressClick = false;
    const enabled = () => canTurn() && !adjustment.open;
    function sheet(name) {
      if (!images.has(name)) {
        const request = loadImage('/static/shop_v2/rsq8-' + name + '.webp');
        images.set(name, request);
        request.catch(() => images.delete(name));
      }
      return images.get(name);
    }
    function sync() {
      const active = enabled();
      controls.hidden = !active;
      if (active) stage.dataset.view = String(current);
      else delete stage.dataset.view;
      $('ws-angle').hidden = !current;
      adjustment.hidden = !!current;
      const help = active ? 'Ziehe den Audi zum Drehen oder nutze die Pfeiltasten. Klicke zum Vergrößern.' :
        adjustment.open ? 'Ziehe das gewählte Rad auf die Radmitte.' : 'Tippe auf ein Rad, um es zu vergrößern.';
      if ($('ws-help').textContent !== help) $('ws-help').textContent = help;
      canvas.setAttribute('aria-label', active ? 'Audi RS Q8. ' + help : label);
    }
    function stopDrag() {
      drag = null;
      stage.classList.remove('ws-turning');
    }
    function reset() {
      version++;
      current = target = 0;
      frame = null;
      stopDrag();
      feedback.hidden = true;
      $('ws-angle-name').textContent = '';
      controls.removeAttribute('aria-busy');
    }
    async function turn(index) {
      if (!enabled()) return;
      const request = ++version;
      target = wrap(index);
      feedback.hidden = true;
      controls.removeAttribute('aria-busy');
      if (current === target) return;
      const view = views[target];
      let next = null;
      if (view) {
        const [name, row, description, ...wheels] = view;
        controls.setAttribute('aria-busy', 'true');
        try {
          const image = await sheet(name);
          if (request !== version) return;
          const height = image.naturalHeight / (name === 'heck-links' ? 2 : 3);
          next = {image, top: row * height, width: image.naturalWidth, height, wheels, description};
        } catch {
          if (request !== version) return;
          target = current;
          feedback.textContent = 'Ansicht konnte nicht geladen werden. Bitte noch einmal drehen.';
          feedback.hidden = false;
          return;
        } finally {
          if (request === version) controls.removeAttribute('aria-busy');
        }
      }
      if (!enabled()) { target = current; return; }
      frame = next;
      current = target;
      $('ws-angle-name').textContent = (frame?.description || 'Rechte Seite') + ' · ' + (current + 1) + ' / ' + views.length;
      redraw();
    }
    $('ws-turn-prev').addEventListener('click', () => turn(target - 1));
    $('ws-turn-next').addEventListener('click', () => turn(target + 1));
    $('ws-turn-home').addEventListener('click', () => {
      turn(0);
      canvas.focus({preventScroll: true});
    });
    canvas.addEventListener('keydown', event => {
      if (!enabled() || event.altKey || event.ctrlKey || event.metaKey) return;
      if (!['ArrowLeft','ArrowRight','Home'].includes(event.key)) return;
      event.preventDefault();
      turn(event.key === 'Home' ? 0 : target + (event.key === 'ArrowRight' ? 1 : -1));
    });
    canvas.addEventListener('pointerdown', event => {
      suppressClick = false;
      if (!enabled() || !event.isPrimary || event.button !== 0) return;
      drag = {id:event.pointerId, x:event.clientX, y:event.clientY, start:target, step:0,
              distance:Math.max(31, canvas.getBoundingClientRect().width / 9)};
      canvas.setPointerCapture(event.pointerId);
    });
    canvas.addEventListener('pointermove', event => {
      if (!drag || drag.id !== event.pointerId || !enabled()) return;
      const dx = drag.x - event.clientX;
      if (!suppressClick) {
        if (Math.abs(dx) < 10 || Math.abs(dx) <= Math.abs(event.clientY - drag.y)) return;
        suppressClick = true;
        stage.classList.add('ws-turning');
      }
      const step = Math.abs(dx) < 10 ? 0 : Math.sign(dx) * (1 + Math.floor((Math.abs(dx) - 10) / drag.distance));
      if (step === drag.step) return;
      drag.step = step;
      turn(drag.start + step);
    });
    for (const type of ['pointerup','pointercancel','lostpointercapture']) {
      canvas.addEventListener(type, event => {
        if (event.pointerId === drag?.id) stopDrag();
      });
    }
    // A drag returning to its start point must not trigger the click-to-zoom handler.
    canvas.addEventListener('click', event => {
      if (suppressClick) { event.stopImmediatePropagation(); suppressClick = false; }
    }, true);
    return {sync, reset, get frame() { return frame; }};
  }
  win.ShopWheelOrbit = {mount};
})(window);
