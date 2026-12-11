(() => {
  const kilometers = new Intl.NumberFormat('de-DE');
  const money = new Intl.NumberFormat('de-DE', { style: 'currency', currency: 'EUR' });
  document.querySelectorAll('[data-mileage-preview]').forEach(form => {
    const input = form.querySelector('input[name="odometer_km"]');
    const output = form.querySelector('[data-mileage-output]');
    const raw = [form.dataset.handoverKm, form.dataset.includedKm, form.dataset.unitCents, form.dataset.rentalCents];
    if (!raw.every(value => typeof value === 'string' && /^\d+$/.test(value))) return;
    const [start, included, unit, rental] = raw.map(Number);
    if (!input || !output || ![start, included, unit, rental].every(Number.isSafeInteger) ||
        [start, included, unit, rental].some(value => value < 0)) return;
    const update = () => {
      output.hidden = true;
      input.setCustomValidity('');
      if (!input.value) return;
      if (!/^\d+$/.test(input.value)) {
        input.setCustomValidity('Bitte den tatsächlichen Zählerstand in ganzen Kilometern eingeben.');
        return;
      }
      const end = Number(input.value);
      if (!Number.isSafeInteger(end) || end > 2000000) return;
      if (end < start) {
        input.setCustomValidity('Der Rückgabestand darf nicht kleiner als der Übergabestand sein.');
        return;
      }
      const driven = end - start;
      const extra = Math.max(0, driven - included);
      const cost = extra * unit;
      if (!Number.isSafeInteger(cost) || !Number.isSafeInteger(rental + cost)) return;
      const values = {
        driven: kilometers.format(driven) + ' km',
        included: kilometers.format(included) + ' km',
        extra: kilometers.format(extra) + ' km',
        unit: money.format(unit / 100),
        cost: money.format(cost / 100),
        total: money.format((rental + cost) / 100),
      };
      Object.entries(values).forEach(([name, value]) => {
        output.querySelector('[data-mileage-' + name + ']').textContent = value;
      });
      output.hidden = false;
    };
    input.addEventListener('input', update);
    update();
  });
})();
