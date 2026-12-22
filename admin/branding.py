"""What makes the app look like one club: its images, colours and home-screen entry.

They keep fixed URLs under /static/, next to the files all clubs share.
"""

import json
from dataclasses import asdict

from flask import Flask, Response, request, send_from_directory

from admin.settings import Settings

FOLDER = "branding"
IMAGES = ("logo.png", "favicon-32.png", "apple-touch-icon.png", "icon-192.png", "icon-maskable-512.png")


def stylesheet(settings: Settings) -> str:
    rules = "".join(f"  --{name.replace('_', '-')}: {value};\n" for name, value in asdict(settings.app.colors).items())
    return f":root {{\n{rules}}}\n"


def manifest(settings: Settings) -> str:
    return json.dumps({
        "name": settings.app.title,
        "short_name": settings.app.title,
        "start_url": "/",
        "display": "standalone",
        "background_color": "#ffffff",  # the icons' own background, so the splash shows no edge
        "theme_color": settings.app.colors.header,
        "icons": [
            {"src": "/static/icon-192.png", "sizes": "192x192", "type": "image/png"},
            {"src": "/static/apple-touch-icon.png", "sizes": "180x180", "type": "image/png"},
            {"src": "/static/icon-maskable-512.png", "sizes": "512x512", "type": "image/png", "purpose": "maskable"},
        ],
    }, ensure_ascii=False, indent=2) + "\n"


def init_app(app: Flask, settings: Settings) -> None:
    folder = settings.club_dir / FOLDER
    missing = [name for name in IMAGES if not (folder / name).is_file()]
    if missing:
        raise RuntimeError(f"{folder}: es fehlt {', '.join(missing)}")
    generated = {
        "club.css": (stylesheet(settings), "text/css"),
        "manifest.webmanifest": (manifest(settings), "application/manifest+json"),
    }

    def static(filename: str) -> Response:
        if filename in IMAGES:
            return send_from_directory(folder, filename)
        if filename not in generated:
            return app.send_static_file(filename)
        text, mimetype = generated[filename]
        resp = Response(text, mimetype=mimetype)
        resp.cache_control.no_cache = True  # like Flask's own static files: ask, then 304
        resp.add_etag()
        return resp.make_conditional(request)

    app.add_url_rule("/static/<path:filename>", endpoint="static", view_func=static)
