"""Marimo notebook with custom expose."""

import marimo

app = marimo.App(width="medium")

with app.setup:
    __expose__ = {"interface": "rest_api"}
