# SPDX-FileCopyrightText: BoxRouter, Inc.
# SPDX-License-Identifier: PolyForm-Shield-1.0.0
def subclasses(x: object) -> list:
    return x.__class__.__subclasses__()
