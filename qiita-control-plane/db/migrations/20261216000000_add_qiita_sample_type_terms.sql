-- migrate:up

-- =============================================================================
-- MORE QIITA SAMPLE TYPE TERMS
-- =============================================================================
--
-- Widens the internally-governed Qiita Sample Type vocabulary and stamps the
-- terminology's version with the date its content changed.

-- No ON CONFLICT clause: a term_id that already exists aborts the migration, so
-- the down migration deletes only rows this one inserted.
INSERT INTO qiita.terminology_term (terminology_idx, term_id, label, alternate_label)
SELECT t.idx, v.term_id, v.label, NULL
  FROM qiita.terminology t,
       (VALUES
           ('air',                          'air'),
           ('air_filter',                   'air filter'),
           ('anaerobic_digester_content',   'anaerobic digester content'),
           ('anal_swab',                    'anal swab'),
           ('animal_feed',                  'animal feed'),
           ('bacterial_isolate',            'bacterial isolate'),
           ('biofilm',                      'biofilm'),
           ('bladder_mucosa',               'bladder mucosa'),
           ('blood',                        'blood'),
           ('bone',                         'bone'),
           ('breast_milk',                  'breast milk'),
           ('breast_tissue',                'breast tissue'),
           ('bronchoalveolar_lavage_fluid', 'bronchoalveolar lavage fluid'),
           ('colon_content',                'colon content'),
           ('colon_mucosa',                 'colon mucosa'),
           ('control_katharoseq',           'control katharoseq'),
           ('control_mock_community',       'control mock community'),
           ('dental_plaque',                'dental plaque'),
           ('dust',                         'dust'),
           ('earwax',                       'earwax'),
           ('fermented_food',               'fermented food'),
           ('fingernail',                   'fingernail'),
           ('food',                         'food'),
           ('fresh_water',                  'fresh water'),
           ('fruit',                        'fruit'),
           ('leaf',                         'leaf'),
           ('lung_tissue',                  'lung tissue'),
           ('marine_sediment',              'marine sediment'),
           ('meconium',                     'meconium'),
           ('menstrual_fluid',              'menstrual fluid'),
           ('mesenteric_fat',               'mesenteric fat'),
           ('nasal_mucus',                  'nasal mucus'),
           ('oral_swab',                    'oral swab'),
           ('oropharynx_mucus',             'oropharynx mucus'),
           ('rectal_swab',                  'rectal swab'),
           ('rhizome',                      'rhizome'),
           ('root',                         'root'),
           ('saliva',                       'saliva'),
           ('sediment',                     'sediment'),
           ('serum',                        'serum'),
           ('skin',                         'skin'),
           ('soil',                         'soil'),
           ('sputum',                       'sputum'),
           ('stem',                         'stem'),
           ('surface',                      'surface'),
           ('tissue',                       'tissue'),
           ('tumor',                        'tumor'),
           ('unknown',                      'unknown'),
           ('urine',                        'urine'),
           ('vaginal_mucus',                'vaginal mucus'),
           ('vaginal_swab',                 'vaginal swab'),
           ('waste_water',                  'waste water'),
           ('whole_gut',                    'whole gut')
       ) AS v(term_id, label)
 WHERE t.name = 'Qiita Sample Type';

-- Move the version only from the value the down migration restores, so a
-- rollback can never write a version this vocabulary did not hold.
DO $$
DECLARE
    updated_count integer;
BEGIN
    UPDATE qiita.terminology
       SET version = '2026-12-14', loaded_at = NOW()
     WHERE name = 'Qiita Sample Type' AND version = '2026-08-27';
    GET DIAGNOSTICS updated_count = ROW_COUNT;
    IF updated_count <> 1 THEN
        RAISE EXCEPTION 'Qiita Sample Type terminology is not at version 2026-08-27';
    END IF;
END
$$;


-- migrate:down

-- The term DELETE aborts the rollback if any metadata row holds one of these
-- terms (the reference is ON DELETE RESTRICT); clear those rows manually first.
DELETE FROM qiita.terminology_term
 WHERE terminology_idx = (
     SELECT idx FROM qiita.terminology WHERE name = 'Qiita Sample Type'
 )
   AND term_id IN (
       'air', 'air_filter', 'anaerobic_digester_content', 'anal_swab',
       'animal_feed', 'bacterial_isolate', 'biofilm', 'bladder_mucosa', 'blood',
       'bone', 'breast_milk', 'breast_tissue', 'bronchoalveolar_lavage_fluid',
       'colon_content', 'colon_mucosa', 'control_katharoseq',
       'control_mock_community', 'dental_plaque', 'dust', 'earwax',
       'fermented_food', 'fingernail', 'food', 'fresh_water', 'fruit', 'leaf',
       'lung_tissue', 'marine_sediment', 'meconium', 'menstrual_fluid',
       'mesenteric_fat', 'nasal_mucus', 'oral_swab', 'oropharynx_mucus',
       'rectal_swab', 'rhizome', 'root', 'saliva', 'sediment', 'serum', 'skin',
       'soil', 'sputum', 'stem', 'surface', 'tissue', 'tumor', 'unknown', 'urine',
       'vaginal_mucus', 'vaginal_swab', 'waste_water', 'whole_gut'
   );

-- The seed's original loaded_at is not stored, so the rollback sets it to the
-- current time, which is when this terminology's content last changed.
UPDATE qiita.terminology
   SET version = '2026-08-27', loaded_at = NOW()
 WHERE name = 'Qiita Sample Type';
