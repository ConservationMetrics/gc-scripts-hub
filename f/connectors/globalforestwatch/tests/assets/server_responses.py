def gfw_integrated_alerts():
    return {
        "data": [
            {
                "latitude": 5.70545,
                "longitude": -55.22595,
                "gfw_integrated_alerts__date": "2024-10-31",
                "gfw_integrated_alerts__confidence": "high",
            },
            {
                "latitude": 5.70545,
                "longitude": -55.22585,
                "gfw_integrated_alerts__date": "2024-10-31",
                "gfw_integrated_alerts__confidence": "medium",
            },
            {
                "latitude": 5.70535,
                "longitude": -55.22595,
                "gfw_integrated_alerts__date": "2024-10-31",
                "gfw_integrated_alerts__confidence": "high",
            },
            {
                "latitude": 5.70535,
                "longitude": -55.22585,
                "gfw_integrated_alerts__date": "2024-10-31",
                "gfw_integrated_alerts__confidence": "high",
            },
            {
                "latitude": 5.69995,
                "longitude": -55.21945,
                "gfw_integrated_alerts__date": "2024-07-03",
                "gfw_integrated_alerts__confidence": "low",
            },
            {
                "latitude": 5.69995,
                "longitude": -55.21935,
                "gfw_integrated_alerts__date": "2024-07-03",
                "gfw_integrated_alerts__confidence": "high",
            },
            {
                "latitude": 5.69985,
                "longitude": -55.21945,
                "gfw_integrated_alerts__date": "2024-07-03",
                "gfw_integrated_alerts__confidence": "high",
            },
            {
                "latitude": 5.69985,
                "longitude": -55.21935,
                "gfw_integrated_alerts__date": "2024-07-03",
                "gfw_integrated_alerts__confidence": "high",
            },
        ]
    }


def gfw_viirs_fire_alerts():
    return {
        "data": [
            {
                "latitude": 5.70545,
                "longitude": -55.22595,
                "alert__date": "2024-10-31",
                "confidence__cat": "h",
            },
            {
                "latitude": 5.70545,
                "longitude": -55.22585,
                "alert__date": "2024-10-31",
                "confidence__cat": "l",
            },
            {
                "latitude": 5.70535,
                "longitude": -55.22595,
                "alert__date": "2024-10-31",
                "confidence__cat": "h",
            },
        ]
    }


def glad_alerts():
    return {
        "data": [
            # January alerts
            {
                "latitude": 5.70545,
                "longitude": -55.22595,
                "glad_alerts__date": "2025-01-15",
                "glad_alerts__confidence": "high",
            },
            {
                "latitude": 5.80545,
                "longitude": -55.32595,
                "glad_alerts__date": "2025-01-20",
                "glad_alerts__confidence": "medium",
            },
            # March alerts
            {
                "latitude": 5.90545,
                "longitude": -55.42595,
                "glad_alerts__date": "2025-03-10",
                "glad_alerts__confidence": "high",
            },
            {
                "latitude": 6.00545,
                "longitude": -55.52595,
                "glad_alerts__date": "2025-03-25",
                "glad_alerts__confidence": "low",
            },
            {
                "latitude": 6.10545,
                "longitude": -55.62595,
                "glad_alerts__date": "2025-03-30",
                "glad_alerts__confidence": "medium",
            },
        ]
    }


def umd_glad_dist_alerts():
    # Field names follow the `umd_glad_dist_alerts` dataset schema on the Data API
    # (`/dataset/umd_glad_dist_alerts/latest/fields`). DIST-ALERT has two confidence
    # levels: "nominal" (2-3 anomalous observations) and "high" (4+).
    return {
        "data": [
            {
                "latitude": 5.70545,
                "longitude": -55.22595,
                "umd_glad_dist_alerts__date": "2025-08-14",
                "umd_glad_dist_alerts__confidence": "high",
            },
            {
                "latitude": 5.70515,
                "longitude": -55.22565,
                "umd_glad_dist_alerts__date": "2025-08-14",
                "umd_glad_dist_alerts__confidence": "nominal",
            },
            {
                "latitude": 5.69985,
                "longitude": -55.21835,
                "umd_glad_dist_alerts__date": "2025-09-02",
                "umd_glad_dist_alerts__confidence": "high",
            },
            {
                "latitude": 5.69955,
                "longitude": -55.21805,
                "umd_glad_dist_alerts__date": "2025-09-27",
                "umd_glad_dist_alerts__confidence": "nominal",
            },
        ]
    }


def nasa_viirs_fire_alerts_months_2025_jan_mar():
    return {
        "data": [
            # January alerts
            {
                "latitude": 5.70545,
                "longitude": -55.22595,
                "alert__date": "2025-01-15",
                "confidence__cat": "h",
            },
            {
                "latitude": 5.80545,
                "longitude": -55.32595,
                "alert__date": "2025-01-20",
                "confidence__cat": "m",
            },
            # March alerts
            {
                "latitude": 5.90545,
                "longitude": -55.42595,
                "alert__date": "2025-03-10",
                "confidence__cat": "h",
            },
            {
                "latitude": 6.00545,
                "longitude": -55.52595,
                "alert__date": "2025-03-25",
                "confidence__cat": "l",
            },
            {
                "latitude": 6.10545,
                "longitude": -55.62595,
                "alert__date": "2025-03-30",
                "confidence__cat": "m",
            },
        ]
    }
