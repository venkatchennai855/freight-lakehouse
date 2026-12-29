_manifest_id STRING,
_created_at TIMESTAMP,
shipments STRUCT<
  shipment: ARRAY<STRUCT<
    shipment_id: STRING,
    customer_id: STRING,
    service_level: STRING,
    booked_at: TIMESTAMP,
    promised_by: TIMESTAMP,
    stops: STRUCT<stop: ARRAY<STRUCT<
      _sequence: INT,
      _type: STRING,
      city: STRING
    >>>,
    packages: STRUCT<package: ARRAY<STRUCT<
      package_id: STRING,
      weight_kg: DOUBLE,
      description: STRING
    >>>
  >>
>
