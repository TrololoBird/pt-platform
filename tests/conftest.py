from collections.abc import Iterator

import numpy as np
import pytest


@pytest.fixture(autouse=True)
def _strict_numpy_math() -> Iterator[None]:
    with np.errstate(divide="raise", invalid="raise", over="raise"):
        yield
