import io
import random
import unittest

import numpy as np
from astropy.io import fits

from arandu.producer import make_alert


class ProducerTests(unittest.TestCase):
    def setUp(self):
        random.seed(42)
        np.random.seed(42)

    def test_cutouts_describe_one_observation(self):
        alert = make_alert(123, observation_mjd=61000.25)
        difference = fits.open(io.BytesIO(alert["cutoutDifference"]))[0]
        science = fits.open(io.BytesIO(alert["cutoutScience"]))[0]
        template = fits.open(io.BytesIO(alert["cutoutTemplate"]))[0]

        np.testing.assert_allclose(science.data - template.data, difference.data, rtol=0, atol=2e-4)
        self.assertEqual(difference.header["CUTTYPE"], "DIFFERENCE")
        self.assertEqual(science.header["MJD-OBS"], 61000.25)
        self.assertEqual(science.header["FILTER"], alert["diaSource"]["band"])
        self.assertEqual(science.header["CRVAL1"], template.header["CRVAL1"])
        self.assertEqual(science.header["CRVAL2"], template.header["CRVAL2"])

    def test_history_is_a_chronological_lightcurve_for_one_object(self):
        alert = make_alert(456, observation_mjd=61000.0)
        current = alert["diaSource"]
        history = alert["prvDiaSources"]
        all_sources = history + [current]

        self.assertEqual([row["midpointMjdTai"] for row in history], sorted(row["midpointMjdTai"] for row in history))
        self.assertTrue(all(row["midpointMjdTai"] < current["midpointMjdTai"] for row in history))
        self.assertTrue(all(abs(row["ra"] - current["ra"]) < 1e-5 for row in history))
        self.assertEqual(alert["diaObject"]["nDiaSources"], len(all_sources))
        self.assertEqual(alert["diaObject"]["firstDiaSourceMjdTai"], history[0]["midpointMjdTai"])
        self.assertEqual(alert["diaObject"]["lastDiaSourceMjdTai"], current["midpointMjdTai"])


if __name__ == "__main__":
    unittest.main()
