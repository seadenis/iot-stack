"""CI: runs inside the mqtt2influx image against a real InfluxDB (host "influx"): the pinned libraries can write and read."""
import datetime
import time

from influxdb import InfluxDBClient

client = InfluxDBClient('influx', 8086, database='ci')
for attempt in range(30):
    try:
        client.ping()
        break
    except OSError:
        if attempt == 29:
            raise
        time.sleep(1)
client.create_database('ci')
now = datetime.datetime.now(datetime.timezone.utc)
points = [(now - datetime.timedelta(seconds=5), 1.5), (now, 2.5)]
assert client.write_points([{'measurement': 'm', 'tags': {'device': 'x'}, 'time': when.isoformat(),
                             'fields': {'value': value, 'text': 'тест'}} for when, value in points])
rows = list(client.query('SELECT * FROM m').get_points())
assert [(row['value'], row['text'], row['device']) for row in rows] == [(1.5, 'тест', 'x'), (2.5, 'тест', 'x')], rows
print('InfluxDB', client.ping(), 'write and read: OK')
