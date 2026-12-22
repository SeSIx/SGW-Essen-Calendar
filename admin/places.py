"""The Maps link for a location."""

from urllib.parse import quote


def maps_url(location: str) -> str:
    return "https://www.google.com/maps/search/?api=1&query=" + quote(location, safe="")
