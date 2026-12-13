"""Exercise the wheel studio, local photo handling and media recovery offline."""
from contextlib import contextmanager
from io import BytesIO
import os
from pathlib import Path
import sys
import unittest
from urllib.parse import urlsplit

from flask import Flask
from PIL import Image
try:
    from playwright.sync_api import expect, sync_playwright
except ImportError:
    sync_playwright = None

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from shop_frontend import create_shop_frontend_blueprint


@unittest.skipUnless(sync_playwright, "Playwright unavailable")
class StudioLoading(unittest.TestCase):
    @contextmanager
    def studio(self, *, retry_first=False):
        app = Flask(__name__, template_folder=str(ROOT / 'templates'), static_folder=str(ROOT / 'static'))
        app.register_blueprint(create_shop_frontend_blueprint())
        app.config['SHOP_FRONTEND_ENABLED'] = True
        client = app.test_client()
        face = dict(reviewed=True, width=160, height=160, cx=80, cy=80,
                    rx=68, ry=68, rotation=0, hub={'x':80, 'y':80})
        products = [dict(id='alloy_wheel:'+format(i, '024x'), name=f'Design {i}', brand='Test',
                         category='alloy_wheel', geometry={'diameter':'18'}, images=[f'/shop/media/rim{i}.png'],
                         photo_face=face) for i in range(12)]
        picture = BytesIO()
        Image.new('RGB', (160,160), 'silver').save(picture, format='PNG')
        requests = []

        def route(resource):
            url = urlsplit(resource.request.url)
            if resource.request.method != 'GET' or url.netloc != 'studio.test':
                return resource.abort()
            if url.path == '/shop/api/v2/products':
                return resource.fulfill(json=dict(items=products, page=1, total=len(products), has_more=False))
            if url.path.startswith('/shop/media/'):
                requests.append((url.path, url.query))
                if retry_first and len(requests) == 1:
                    return resource.fulfill(status=503, headers={'Cache-Control':'no-store'})
                return resource.fulfill(body=picture.getvalue(), content_type='image/png')
            with client.get(url.path) as response:
                return resource.fulfill(status=response.status_code, body=response.data, content_type=response.content_type)

        with sync_playwright() as pw:
            executable = os.environ.get('PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH', pw.chromium.executable_path)
            if not Path(executable).is_file():
                self.skipTest('Chromium unavailable')
            with pw.chromium.launch(executable_path=executable) as browser:
                page = browser.new_page(viewport={'width':390, 'height':600})
                page.route('**/*', route)
                page.goto('http://studio.test/shop/felgenstudio/')
                yield page, requests

    def test_selected_image_recovers_before_grid_downloads(self):
        with self.studio(retry_first=True) as (page, requests):
            expect(page.locator('#ws-status')).to_contain_text('Felgenansicht geladen')
            self.assertEqual(requests[:2], [('/shop/media/rim0.png', ''), ('/shop/media/rim0.png', 'shop_retry=1')])
            self.assertNotIn('/shop/media/rim11.png', [path for path, _ in requests])
            last = page.get_by_role('button', name='Design 11 am Auto ansehen')
            last.scroll_into_view_if_needed()
            expect(last.locator('img')).to_have_js_property('naturalWidth', 160)
            last.click()
            expect(page.locator('#ws-look-name')).to_have_text('Design 11')
            expect(page.locator('#ws-status')).to_contain_text('Felgenansicht geladen')

    def test_rsq8_local_photo_comparison_and_return(self):
        # On a solid blue photo, all contrasting pixels come from the simulated wheels.
        photo = BytesIO()
        Image.new('RGB', (640, 400), 'blue').save(photo, format='PNG')
        upload = dict(name='seite.png', mimeType='image/png', buffer=photo.getvalue())
        with self.studio() as (page, _):
            kind = page.locator('#ws-image-kind')
            preview = page.locator('#ws-canvas')
            original = page.locator('#ws-before')
            compare = page.locator('#ws-compare')
            demo = page.locator('#ws-demo')
            expect(kind).to_contain_text('Audi RS Q8')
            expect(page.locator('#ws-look-name')).to_have_text('Design 0')
            expect(preview).to_be_visible()
            expect(page.locator('#ws-photo-empty')).to_be_hidden()
            page.wait_for_function('() => window.ShopWheelStudioViewport?.getScene().ready', timeout=5000)
            demo_size = preview.evaluate('c => [c.width, c.height]')

            def choose_photo():
                page.locator('#ws-photo-input').set_input_files(upload)
                expect(demo).to_be_visible()
                expect(preview).to_have_js_property('width', 640)
                expect(preview).to_have_js_property('height', 400)
                expect(kind).not_to_contain_text('Audi RS Q8')

            choose_photo()
            # Wait for both the local image and the asynchronous design preview.
            has_wheels = """() => {
                const c = document.querySelector('#ws-canvas');
                const pixels = c.getContext('2d').getImageData(0, 0, c.width, c.height).data;
                let count = 0;
                for (let i = 0; i < pixels.length; i += 4) {
                    if (pixels[i] > 30 && ++count > 100) return true;
                }
                return false;
            }"""
            page.wait_for_function(has_wheels, timeout=5000)
            original.click()
            expect(original).to_have_attribute('aria-pressed', 'true')
            self.assertFalse(page.evaluate(has_wheels))
            original.click()
            self.assertTrue(page.evaluate(has_wheels))
            compare.press('Home')
            expect(compare).to_have_value('0')
            self.assertFalse(page.evaluate(has_wheels))
            demo.click()
            expect(kind).to_contain_text('Audi RS Q8')
            expect(compare).to_have_value('100')
            expect(original).to_have_attribute('aria-pressed', 'false')
            self.assertEqual(preview.evaluate('c => [c.width, c.height]'), demo_size)
            expect(page.locator('#ws-look-name')).to_have_text('Design 0')
            choose_photo()
            page.locator('#ws-clear').click()
            expect(page.locator('#ws-photo-input')).to_have_value('')
            page.wait_for_function("""() => {
                const c = document.querySelector('#ws-canvas');
                const [r, g, b] = c.getContext('2d').getImageData(0, 0, 1, 1).data;
                return r !== 0 || g !== 0 || b !== 255;
            }""", timeout=5000)

    def test_design_arrows_keep_active_tile_in_view_and_exit_original(self):
        with self.studio() as (page, _):
            expect(page.locator('#ws-status')).to_contain_text('Felgenansicht geladen')
            page.locator('#ws-before').click()
            for button, index in (('prev', 11), ('next', 0), ('next', 1)):
                page.locator(f'#ws-{button}-design').click()
                expect(page.locator('#ws-look-name')).to_have_text(f'Design {index}')
                expect(page.locator('#ws-status')).to_contain_text('Felgenansicht geladen')
                expect(page.locator('#ws-before')).to_have_attribute('aria-pressed', 'false')
                expect(page.locator('#ws-compare')).to_have_value('100')
                active = page.locator('.ws-family[aria-pressed=true]')
                expect(active).to_have_text(f'Design {index}')
                grid = page.locator('#ws-family-grid').bounding_box()
                card = active.bounding_box()
                self.assertGreaterEqual(card['x'], grid['x'] - 1)
                self.assertLessEqual(card['x'] + card['width'], grid['x'] + grid['width'] + 1)

    def test_rsq8_turntable_cycles_distinct_views_and_preserves_design(self):
        with self.studio() as (page, _):
            stage = page.locator('#ws-stage')
            preview = page.locator('#ws-canvas')
            compare = page.locator('#ws-compare')
            original = page.locator('#ws-before')
            expect(page.locator('#ws-orbit')).to_be_visible()
            expect(stage).to_have_attribute('data-view', '0')
            page.locator('#ws-next-design').click()
            expect(page.locator('#ws-look-name')).to_have_text('Design 1')
            expect(compare).to_be_enabled()

            # Compare tiny canvas snapshots so changing only the view counter cannot pass.
            def sample():
                return preview.evaluate("""canvas => {
                    const thumb = document.createElement('canvas');
                    thumb.width = 64;
                    thumb.height = 36;
                    thumb.getContext('2d').drawImage(canvas, 0, 0, 64, 36);
                    return thumb.toDataURL();
                }""")

            views = [sample()]
            for index in range(1, 12):
                with self.subTest(view=index):
                    page.locator('#ws-turn-next').click()
                    expect(stage).to_have_attribute('data-view', str(index))
                    if index in (3, 9):
                        expect(compare).to_be_disabled()
                    else:
                        expect(compare).to_be_enabled()
                        expect(page.locator('#ws-look-name')).to_have_text('Design 1')
                    views.append(sample())
                    if index == 1:
                        original.click()
                        self.assertNotEqual(sample(), views[1])
                        original.click()
                        self.assertEqual(sample(), views[1])
            self.assertEqual(len(set(views)), 12)
            page.locator('#ws-turn-next').click()
            expect(stage).to_have_attribute('data-view', '0')
            self.assertEqual(sample(), views[0])
            page.locator('#ws-turn-prev').click()
            expect(stage).to_have_attribute('data-view', '11')

    def test_rsq8_drag_keyboard_zoom_and_photo_isolation(self):
        with self.studio() as (page, _):
            preview = page.locator('#ws-canvas')
            orbit = page.locator('#ws-orbit')
            stage = page.locator('#ws-stage')
            dialog = page.locator('dialog.ws-large-dialog')
            expect(orbit).to_be_visible()
            for key, index in (('ArrowRight', 1), ('ArrowLeft', 0), ('ArrowLeft', 11), ('Home', 0)):
                preview.press(key)
                expect(stage).to_have_attribute('data-view', str(index))
            # The first visit's consent panel may cover the drag start on short screens.
            consent = page.locator('#gaertner-ads-consent')
            if consent.is_visible():
                consent.get_by_role('button', name='Nein danke').click()
                expect(consent).to_be_hidden()
            preview.scroll_into_view_if_needed()
            box = preview.bounding_box()
            x, y = box['x'] + box['width'] * .75, box['y'] + box['height'] * .5
            page.mouse.move(x, y)
            page.mouse.down()
            page.mouse.move(x - box['width'] * .3, y, steps=8)
            page.mouse.up()
            expect(stage).not_to_have_attribute('data-view', '0')
            expect(dialog).to_be_hidden()
            preview.click()
            expect(dialog).to_be_visible()
            page.keyboard.press('Escape')
            expect(dialog).to_be_hidden()

            photo = BytesIO()
            Image.new('RGB', (640, 400), 'blue').save(photo, format='PNG')
            page.locator('#ws-photo-input').set_input_files(
                dict(name='seite.png', mimeType='image/png', buffer=photo.getvalue()))
            expect(preview).to_have_js_property('width', 640)
            expect(orbit).to_be_hidden()
            view = stage.get_attribute('data-view')
            preview.press('ArrowRight')
            self.assertEqual(stage.get_attribute('data-view'), view)
            page.locator('#ws-demo').click()
            expect(orbit).to_be_visible()
            expect(stage).to_have_attribute('data-view', '0')

    def test_rsq8_zoom_and_responsive_width(self):
        with self.studio() as (page, _):
            expect(page.locator('#ws-image-kind')).to_contain_text('Audi RS Q8')
            expect(page.locator('#ws-look-name')).to_have_text('Design 0')
            preview = page.locator('#ws-canvas')
            dialog = page.locator('dialog.ws-large-dialog')
            for width in (320, 390, 768, 1440):
                with self.subTest(width=width):
                    page.set_viewport_size(dict(width=width, height=800))
                    expect(preview).to_be_visible()
                    bounds = preview.bounding_box()
                    self.assertGreaterEqual(bounds['x'], -1)
                    self.assertLessEqual(bounds['x'] + bounds['width'], width + 1)
                    self.assertLessEqual(page.evaluate('document.documentElement.scrollWidth'), width)
            page.locator('#ws-enlarge').click()
            expect(dialog.locator('canvas')).to_be_visible()
            expect(dialog).to_have_attribute('data-zoom', '1')
            dialog.get_by_role('button', name='Vergrößern').click()
            self.assertGreater(float(dialog.get_attribute('data-zoom')), 1)
            page.keyboard.press('Escape')
            expect(dialog).to_be_hidden()
