import requests
import polars as pl

def get_open_snotel_details(snotel,tf):
    url = f"https://opensnotel.com/api/v1/stations/{snotel}"
    response = requests.get(
        url,
        timeout=30,
    )
    response.raise_for_status()
    data = response.json()['data']

    snotel_details = {
        'id':data['id'],
         'name':data['name'],
        'state':data['stateCode'],
         'lat':data['latitude'],
         'lon':data['longitude'],
         'elevation':data['elevationFt'],
        'timezone':tf.timezone_at(lng=data["longitude"], lat=data["latitude"]),
        'is_active':data['isActive'],
    }


    return snotel_details

def get_open_snotel_readings(snotel_dict):

    end = datetime.now(timezone.utc)
    start = end - timedelta(hours=170)

    url = f"https://opensnotel.com/api/v1/stations/{snotel_dict['id']}/observations"

    # WTEQ is requested separately because of different returned values due to underlying api
    REQUEST_GROUPS = ["WTEQ", "SNWD,TOBS"]
    ELEMENT_NAMES = {"WTEQ": "swe_in", "SNWD": "snow_depth_in", "TOBS": "temperature_f"}

    rows = []
    for elements in REQUEST_GROUPS:
        response = requests.get(
            url,
            params={
                "from": start.date().isoformat(),
                "to": end.date().isoformat(),
                "elements": elements,
                "duration": "HOURLY",
            },
            timeout=30,
        )
        response.raise_for_status()

        for series in response.json()["data"]:
            for reading in series["readings"]:
                rows.append(
                    {
                        "datetime": reading["observedAt"],
                        "data_type": ELEMENT_NAMES[series["elementCode"]],
                        "value": reading["value"],
                    }
                )

    # Formatting results into a dataframe
    return (pl.DataFrame(rows)
           .with_columns(
               datetime_local=pl.col("datetime").str.to_datetime(time_zone='UTC')
            .dt.convert_time_zone(snotel_dict['timezone'])
            .dt.replace_time_zone(None) ,
            snotel=pl.lit(snotel_dict['name'])

           )
        .select(
            'snotel','datetime_local','data_type','value'
        )
           )