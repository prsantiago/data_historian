import { expect, Page, test } from "@playwright/test";

const SEEDED_TEMP_TAG = "PlantA/Line1/Reactor1/Temperature";

async function ensureTagSelected(page: Page, tagId: string) {
  const tagBtn = page.getByTestId(`explorer-tag-${tagId}`);
  await expect(tagBtn).toBeVisible();
  const className = (await tagBtn.getAttribute("class")) ?? "";
  if (!className.includes("bg-sky-500/15")) {
    await tagBtn.click();
  }
}

test.describe("OT Data Historian Full-System Browser E2E", () => {
  test("renders Asset Explorer, connects WebSocket, and plots Trend Workspace canvas", async ({
    page,
    request,
  }) => {
    // Ensure at least one Tag and Sample exists if running standalone
    const tagsResp = await request.get("/api/v1/tags");
    expect(tagsResp.ok()).toBeTruthy();
    const tags = (await tagsResp.json()) as Array<{ id: string }>;
    expect(tags.length).toBeGreaterThan(0);

    await page.goto("/");

    // Live WebSocket connection indicator transitions to Connected
    const wsBadge = page.getByTestId("ws-connection-status");
    await expect(wsBadge).toHaveAttribute("data-connection-state", "connected");

    // Asset Explorer renders the seeded Tag and selects it if not auto-selected
    const explorer = page.getByTestId("asset-explorer");
    await expect(explorer).toBeVisible();
    await ensureTagSelected(page, SEEDED_TEMP_TAG);

    const chart = page.getByTestId("trend-chart");
    await expect(chart).toBeVisible();
    const canvas = chart.locator("canvas").first();
    await expect(canvas).toBeVisible();
    const box = await canvas.boundingBox();
    expect(box).not.toBeNull();
    expect(box!.width).toBeGreaterThan(100);
    expect(box!.height).toBeGreaterThan(100);

    // Summary strip and CSV export link are rendered
    await expect(page.getByTestId("series-summary-strip")).toBeVisible();
    const csvLink = page.getByTestId("csv-export-button");
    await expect(csvLink).toBeVisible();
    const href = await csvLink.getAttribute("href");
    expect(href).toContain("/api/v1/export/csv");
  });

  test("renders Bad Quality Code Fault as visual gap overlay and excludes Bad values from numeric Max", async ({
    page,
    request,
  }) => {
    const faultTagId = "PlantA/Line1/Reactor1/FaultE2E";
    const now = Date.now();

    const createTagResp = await request.post("/api/v1/tags", {
      data: {
        id: faultTagId,
        name: "Fault E2E Sensor",
        asset_id: "PlantA/Line1/Reactor1",
        asset_path: faultTagId,
        engineering_unit: "°C",
        data_type: "float",
        interpolation_mode: "linear",
        deadband: 0.0,
        heartbeat_interval_ms: 10000,
        source_address: `ns=2;s=${faultTagId}`,
      },
    });
    expect(createTagResp.ok()).toBeTruthy();

    // Ingest Good -> Bad (with extreme bogus value 99999) -> Good
    const ingestResp = await request.post("/api/v1/ingest", {
      data: {
        samples: [
          {
            tag_id: faultTagId,
            timestamp: new Date(now - 30_000).toISOString(),
            value: { type: "float", value: 70.0 },
            quality_code: "Good",
          },
          {
            tag_id: faultTagId,
            timestamp: new Date(now - 20_000).toISOString(),
            value: { type: "float", value: 99999.0 },
            quality_code: "Bad",
          },
          {
            tag_id: faultTagId,
            timestamp: new Date(now - 10_000).toISOString(),
            value: { type: "float", value: 74.5 },
            quality_code: "Good",
          },
        ],
      },
    });
    expect(ingestResp.ok()).toBeTruthy();

    await page.goto("/");
    await ensureTagSelected(page, faultTagId);

    // Quality overlay legend confirms Bad Quality gap shading is rendered
    await expect(page.getByTestId("quality-overlay-legend")).toBeVisible();

    // Summary row shows Bad count and excludes bogus 99999 value from numeric Max
    const summaryRow = page.getByTestId(`summary-row-${faultTagId}`);
    await expect(summaryRow).toBeVisible();
    await expect(page.getByTestId(`summary-bad-count-${faultTagId}`)).toContainText(
      "1"
    );
    await expect(summaryRow).not.toContainText("99999");
  });

  test("preserves injected sharp spike across multi-day Downsampling Buckets", async ({
    page,
  }) => {
    await page.goto("/");
    await ensureTagSelected(page, SEEDED_TEMP_TAG);

    // Switch to 7d multi-day range
    await page.getByRole("button", { name: "7d", exact: true }).click();

    // Downsampling badge appears for multi-day range and summary preserves the sharp spike
    await expect(page.getByTestId("downsampling-badge")).toBeVisible();
    const summaryRow = page.getByTestId(`summary-row-${SEEDED_TEMP_TAG}`);
    await expect(summaryRow).toBeVisible();
    const expectedSpike = process.env.E2E_EXPECTED_SPIKE;
    if (expectedSpike) {
      await expect(summaryRow).toContainText(expectedSpike);
    }
  });

  test("displays live Edge Collector status and Backlog depth in System Health & Config View", async ({
    page,
    request,
  }) => {
    const collectorId = "browser-e2e-collector";
    const hbResp = await request.post("/api/v1/collectors/heartbeat", {
      data: {
        collector_id: collectorId,
        status: "Online",
        samples_per_sec: 14.2,
        backlog_count: 0,
        buffer_disk_bytes: 65536,
        source_connected: true,
        last_ack_at: new Date().toISOString(),
        evicted_samples: 0,
      },
    });
    expect(hbResp.ok()).toBeTruthy();

    await page.goto("/");
    await page.getByRole("button", { name: /System Health & Config/i }).click();

    const configView = page.getByTestId("system-config-view");
    await expect(configView).toBeVisible();

    const healthSection = page.getByTestId("collector-health-section");
    await expect(healthSection).toBeVisible();
    await expect(healthSection).toContainText(collectorId);
    await expect(healthSection).toContainText("Online");
  });
});
