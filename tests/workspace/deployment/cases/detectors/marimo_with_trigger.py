"""Marimo notebook with extra triggers."""

import marimo

app = marimo.App(width="medium")

with app.setup:
    __trigger__ = "tag:refresh"
