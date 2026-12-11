"""Private vehicle damage history; no rental, payment or contract mutation."""
import hmac
from uuid import uuid4

from flask import Blueprint, abort, flash, redirect, render_template, request, session, url_for

from mietwagen_checkout import locked_vehicle
from mos_vehicle_damage import add_damage, history, resolve_damage


def register_vehicle_damages(portal):
    bp = Blueprint('mos_vehicle_damages', __name__)

    @bp.after_request
    def private(response):
        response.headers['Cache-Control'] = 'private, no-store, max-age=0'
        response.headers['X-Robots-Tag'] = 'noindex, nofollow'
        response.headers['Referrer-Policy'] = 'no-referrer'
        return response

    def csrf():
        expected, actual = session.get('csrf_token'), request.form.get('csrf_token', '')
        if not isinstance(expected, str) or not expected or not hmac.compare_digest(expected.encode(), actual.encode()):
            abort(400)

    def destination(db, vehicle_id):
        hold_id = request.form.get('hold_id', '').strip()
        if not hold_id:
            return '', url_for('.detail', vehicle_id=vehicle_id)
        hold = db.execute('SELECT mietfahrzeug_id FROM miet_checkout_holds WHERE id=?', (hold_id,)).fetchone()
        if not hold or hold['mietfahrzeug_id'] != vehicle_id:
            abort(400)
        return hold_id, url_for('mos_public.admin_bookings', hold_id=hold_id, step='handover', _anchor='damage-' + hold_id)

    @bp.get('/admin/mietfahrzeuge/<int:vehicle_id>/schaeden')
    @portal.admin_required
    def detail(vehicle_id):
        db = portal.get_db()
        try:
            vehicle = db.execute('SELECT * FROM mietfahrzeuge WHERE id=?', (vehicle_id,)).fetchone()
            if not vehicle:
                abort(404)
            records = history(db, vehicle_id)
        finally:
            db.close()
        return render_template('mos_public/vehicle_damage.html', vehicle=dict(vehicle), records=records,
                               damage_form_key=str(uuid4()), live=True)

    @bp.post('/admin/mietfahrzeuge/<int:vehicle_id>/schaeden')
    @portal.admin_required
    def add(vehicle_id):
        csrf()
        with locked_vehicle(portal, vehicle_id) as (db, _):
            hold_id, target = destination(db, vehicle_id)
            try:
                add_damage(db, vehicle_id, position=request.form.get('position', ''),
                           description=request.form.get('description', ''),
                           operator_name=request.form.get('operator_name', ''), source_hold_id=hold_id,
                           request_key=request.form.get('request_id', ''))
            except ValueError as exc:
                flash(str(exc), 'warning')
            else:
                flash('Schaden am Fahrzeug gespeichert. Er bleibt bis zur dokumentierten Behebung als Vorschaden sichtbar.', 'success')
        return redirect(target, code=303)

    @bp.post('/admin/mietfahrzeuge/<int:vehicle_id>/schaeden/<damage_id>/behoben')
    @portal.admin_required
    def resolve(vehicle_id, damage_id):
        csrf()
        with locked_vehicle(portal, vehicle_id) as (db, _):
            _, target = destination(db, vehicle_id)
            try:
                if request.form.get('repaired') != 'yes':
                    raise ValueError('Bitte die tatsächlich erfolgte Behebung bestätigen.')
                resolve_damage(db, vehicle_id, damage_id, operator_name=request.form.get('operator_name', ''),
                               note=request.form.get('note', ''))
            except ValueError as exc:
                flash(str(exc), 'warning')
            else:
                flash('Behebung dokumentiert. Neue Verträge übernehmen diesen Schaden nicht mehr; die Historie bleibt erhalten.', 'success')
        return redirect(target, code=303)

    portal.app.register_blueprint(bp)
    return bp
