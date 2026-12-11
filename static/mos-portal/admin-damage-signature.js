(() => {
  document.querySelectorAll('[data-damage-signature]').forEach(section => {
    const form = section.closest('form');
    const pad = section.querySelector('[data-damage-pad]');
    const field = section.querySelector('[data-damage-signature-data]');
    const file = section.querySelector('[data-damage-file]');
    const error = section.querySelector('[data-damage-signature-error]');
    const ctx = pad.getContext('2d');
    let drawing = false, ink = false, pending = false, generation = 0;
    ctx.strokeStyle = '#17202a'; ctx.lineWidth = 3; ctx.lineCap = 'round'; ctx.lineJoin = 'round';
    const fail = message => { error.textContent = message; error.hidden = false; error.focus(); };
    const point = event => {
      const box = pad.getBoundingClientRect();
      return [(event.clientX - box.left) * pad.width / box.width,
              (event.clientY - box.top) * pad.height / box.height];
    };
    pad.addEventListener('pointerdown', event => {
      generation++; pending = false; drawing = true; error.hidden = true;
      pad.setPointerCapture(event.pointerId); ctx.beginPath(); ctx.moveTo(...point(event));
    });
    pad.addEventListener('pointermove', event => {
      if (!drawing) return;
      ctx.lineTo(...point(event)); ctx.stroke(); ink = true;
    });
    ['pointerup', 'pointercancel'].forEach(name => pad.addEventListener(name, () => { drawing = false; }));
    section.querySelector('[data-damage-clear]').addEventListener('click', () => {
      generation++; pending = false; drawing = false; ink = false; field.value = ''; file.value = '';
      ctx.clearRect(0, 0, pad.width, pad.height); error.hidden = true;
    });
    file.addEventListener('change', () => {
      const selected = file.files[0];
      if (!selected) return;
      const attempt = ++generation;
      if (selected.type !== 'image/png' || selected.size > 40000) {
        pending = false; file.value = ''; fail('Bitte eine gezeichnete PNG-Unterschrift bis 40 KB auswählen.'); return;
      }
      pending = true;
      const reader = new FileReader(), image = new Image();
      image.onload = () => {
        if (attempt !== generation) return;
        pending = false; ctx.clearRect(0, 0, pad.width, pad.height);
        const scale = Math.min(pad.width / image.width, pad.height / image.height);
        ctx.drawImage(image, (pad.width - image.width * scale) / 2,
                      (pad.height - image.height * scale) / 2, image.width * scale, image.height * scale);
        ink = true; error.hidden = true;
      };
      image.onerror = reader.onerror = () => {
        if (attempt !== generation) return;
        pending = false; file.value = ''; fail('Die PNG-Unterschrift konnte nicht gelesen werden.');
      };
      reader.onload = () => { if (attempt === generation) image.src = reader.result; };
      reader.readAsDataURL(selected);
    });
    form.addEventListener('submit', event => {
      if (pending || !ink) {
        event.preventDefault();
        fail(pending ? 'Die Unterschrift wird noch geladen.' : 'Bitte die Vorschäden vom Kunden neu unterschreiben lassen.');
        return;
      }
      field.value = pad.toDataURL('image/png');
    });
  });
})();
