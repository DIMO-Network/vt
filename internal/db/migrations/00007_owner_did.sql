-- +goose Up
-- +goose StatementBegin

-- A webhook is owned by the DID that signed in at dauth to make it, where it
-- used to be owned by a developer licence's Ethereum address.
--
-- No DID can be worked out from a licence address, so a webhook made before
-- this migration keeps its row under an owner that is not a DID
-- ('legacy:0x<address>'). No sign-in can name that owner, and the webhook
-- cache loads only webhooks a DID owns, so such a row is kept but never
-- listed, changed or fired.
ALTER TABLE triggers ADD COLUMN owner_did text;
UPDATE triggers SET owner_did = 'legacy:0x' || encode(developer_license_address, 'hex');
ALTER TABLE triggers ALTER COLUMN owner_did SET NOT NULL;

DROP INDEX triggers_devaddr_display_name_uniq_ci;
ALTER TABLE triggers DROP COLUMN developer_license_address;

-- Display names are unique per owner among webhooks that are not deleted.
CREATE UNIQUE INDEX triggers_owner_display_name_uniq ON triggers USING btree (owner_did, display_name) WHERE (status <> 'deleted'::text);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

-- Only a legacy owner has an address to go back to. A webhook a DID owns
-- gets the 16-byte MD5 of the DID: no licence address is that long, and it
-- keeps one owner's display names apart from another's for the index below.
ALTER TABLE triggers ADD COLUMN developer_license_address bytea;
UPDATE triggers SET developer_license_address = CASE
    WHEN owner_did LIKE 'legacy:0x%' THEN decode(substr(owner_did, 10), 'hex')
    ELSE decode(md5(owner_did), 'hex')
END;
ALTER TABLE triggers ALTER COLUMN developer_license_address SET NOT NULL;

DROP INDEX triggers_owner_display_name_uniq;
ALTER TABLE triggers DROP COLUMN owner_did;

CREATE UNIQUE INDEX triggers_devaddr_display_name_uniq_ci ON triggers USING btree (developer_license_address, display_name) WHERE (status <> 'deleted'::text);

-- +goose StatementEnd
