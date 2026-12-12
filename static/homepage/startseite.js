// Erst beim Blättern laden wir das nächste Motiv. Ohne Skript bleibt das Titelbild stehen.
(() => {
  const stage = document.querySelector('.hero-media');
  const controls = document.querySelector('.sample-controls');
  if (!stage || !controls) return;
  const template = controls.querySelector('template');
  const slides = document.importNode(template.content, true);
  const images = [stage.querySelector('img'), ...slides.querySelectorAll('img')];
  const counter = controls.querySelector('.sample-counter');
  const [back, next] = controls.querySelectorAll('button');
  let chosen = 0;
  async function move(step) {
    const index = chosen = (chosen + step + images.length) % images.length;
    const image = images[index];
    image.loading = 'eager';
    try {
      await image.decode();
    } catch {
      // Nach einem Ladefehler beim nächsten Blättern einen neuen Versuch zulassen.
      if (images[index] === image) {
        const retry = image.cloneNode(false);
        retry.loading = 'lazy';
        images[index] = retry;
      }
      if (chosen === index) chosen = Number(stage.dataset.slide);
      return;
    }
    if (chosen !== index) return;
    stage.replaceChildren(image);
    stage.dataset.slide = index;
    counter.firstElementChild.textContent = String(index + 1).padStart(2, '0');
    counter.style.setProperty('--slide', index);
  }
  back.addEventListener('click', () => move(-1));
  next.addEventListener('click', () => move(1));
  controls.hidden = false;
})();
