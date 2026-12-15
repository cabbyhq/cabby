CREATE TRIGGER "cabby_broadcasts_notify" AFTER INSERT ON "public"."cabby_broadcasts" FOR EACH STATEMENT EXECUTE FUNCTION "public"."cabby_broadcasts_notify"();
