from pyflux.api.server import create_api

from .distributed import app

api = create_api(app)
