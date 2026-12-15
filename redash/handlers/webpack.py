import json
import os

from flask import url_for

from redash import settings

# The manifest sits next to the assets it lists (the default is ../client/dist from the redash package, as before)
WEBPACK_MANIFEST_PATH = os.path.join(settings.STATIC_ASSETS_PATH, "asset-manifest.json")


def configure_webpack(app):
    app.extensions["webpack"] = {"assets": None}

    def get_asset(path):
        assets = app.extensions["webpack"]["assets"]
        # in debug we read in this file each request
        if assets is None or app.debug:
            try:
                with open(WEBPACK_MANIFEST_PATH) as fp:
                    assets = json.load(fp)
            except IOError:
                app.logger.exception("Unable to load webpack manifest")
                assets = {}
            app.extensions["webpack"]["assets"] = assets
        return url_for("static", filename=assets.get(path, path))

    @app.context_processor
    def webpack_assets():
        return {"asset_url": get_asset}
