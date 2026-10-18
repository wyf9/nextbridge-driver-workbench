"""Workbench control-plane driver for NextBridge.

Imported by NextBridge either through the ``nextbridge.drivers`` entry-point
group (recommended) or through ``global.plugins.drivers.external`` in the
config file.  The module registers itself with ``drivers.registry`` at import
time, so importing it from a plain Python environment outside NextBridge is
not supported — use ``nextbridge_workbench.pair`` for the pairing CLI, which
has no NextBridge imports.
"""

__version__ = "0.1.0"
