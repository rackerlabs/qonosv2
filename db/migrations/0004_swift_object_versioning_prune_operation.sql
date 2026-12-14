-- Align swift_object_versioning schema (add prune operation, prune thresholds, etc.)

UPDATE action_types
SET
  name = 'Swift object versioning',
  description = 'Version Swift container objects (snapshot copies into an archive; prune trims stored versions)',
  action_parameters_schema = JSON_OBJECT(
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
  )
WHERE action_type = 'swift_object_versioning';