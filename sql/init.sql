-- Create a table to hold our streaming click data
CREATE TABLE IF NOT EXISTS live_website_clicks (
    id SERIAL PRIMARY KEY,
    user_id INT NOT NULL,
    page_visited VARCHAR(50) NOT NULL,
    clicked_at TIMESTAMP NOT NULL,
    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);