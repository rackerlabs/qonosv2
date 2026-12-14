-- swift_object_versioning action type

INSERT IGNORE INTO action_types (action_type, name, description, action_parameters_schema, enabled)
VALUES (
  'swift_object_versioning',
  'Swift object versioning',
  'Version Swift container objects (snapshot copies into an archive; prune trims stored versions)',
  JSON_OBJECT(
    'type', 'object',
    'properties', JSON_OBJECT(
      'container', JSON_OBJECT('type', 'string'),
      'operation', JSON_OBJECT('type', 'string', 'enum', JSON_ARRAY('snapshot', 'prune')),
      'target_container', JSON_OBJECT('type', 'string'),
      'object_prefix', JSON_OBJECT('type', 'string'),
      'max_versions', JSON_OBJECT('type', 'integer'),
      'max_age_days', JSON_OBJECT('type', 'integer')
    ),
    'required', JSON_ARRAY('container', 'operation'),
    'additionalProperties', true
  ),
  TRUE
);