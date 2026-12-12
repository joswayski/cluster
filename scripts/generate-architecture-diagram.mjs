// 3D architecture diagram for the README, adapted from joswayski/caper's generator.
// node scripts/generate-architecture-diagram.mjs [--check]
// Edit the layout below (grid units: x runs right, y runs toward the viewer), then regenerate.
// The script warns when a label would cover a model or another label.
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { logos } from "./architecture-diagram-logos.mjs";

const root = new URL("../", import.meta.url);
const read = (path, encoding) => readFileSync(new URL(path, root), encoding);
const output = fileURLToPath(new URL("docs/architecture.svg", root));

// Camera: turned 15° from the x axis and looking down about 38°, so the flow reads left to right.
const UNIT = 30;
const AZIMUTH = (15 * Math.PI) / 180;
const [SA, CA] = [Math.sin(AZIMUTH), Math.cos(AZIMUTH)];
const [SE, CE] = [0.62, Math.sqrt(1 - 0.62 ** 2)];
const FLOOR = 0.3;
const project = (x, y, z = 0) => [(x * CA - y * SA) * UNIT, (x * SA + y * CA) * SE * UNIT - z * CE * UNIT];
const fixed = (n) => n.toFixed(2).replace(/\.?0+$/, "");
const point = (x, y, z) => project(x, y, z).map(fixed).join(",");
// Local drawing planes, in grid units: the floor (u along x, v along y) and an upright face toward the viewer (u along x, v down).
const floorPlane = (x, y, z) =>
  `matrix(${fixed(CA * UNIT)},${fixed(SA * SE * UNIT)},${fixed(-SA * UNIT)},${fixed(CA * SE * UNIT)},${point(x, y, z)})`;
const frontPlane = (x, y, z) =>
  `matrix(${fixed(CA * UNIT)},${fixed(SA * SE * UNIT)},0,${fixed(CE * UNIT)},${point(x, y, z)})`;
// Screen angle of the x axis, so text can run along the floor's edges.
const EDGE_ANGLE = (Math.atan2(SA * SE, CA) * 180) / Math.PI;
const escape = (text) => text.replaceAll("&", "&amp;").replaceAll("<", "&lt;");
const shade = (hex, amount) => {
  const n = parseInt(hex.slice(1), 16);
  const channel = (shift) => Math.round(((n >> shift) & 255) * amount);
  return `#${((channel(16) << 16) | (channel(8) << 8) | channel(0)).toString(16).padStart(6, "0")}`;
};

const palettes = {
  client: { top: "#F1EDE4", left: "#D3CDC1", right: "#A8A295" },
  graphite: { top: "#4A4F53", left: "#2E3134", right: "#222427" },
  cloudflare: { top: "#C9603F", left: "#B64D32", right: "#853823" },
  aws: { top: "#7C9657", left: "#637A43", right: "#475831" },
  neutral: { top: "#4A4F53", left: "#34383B", right: "#26292C" },
};

// Screen-space bounds, collected per model so labels can be placed under it and checked for overlaps.
let bounds;
const grow = ([x, y]) => {
  bounds[0] = Math.min(bounds[0], x);
  bounds[1] = Math.min(bounds[1], y);
  bounds[2] = Math.max(bounds[2], x);
  bounds[3] = Math.max(bounds[3], y);
};
const polygon = (fill, points) => {
  points.forEach((p) => grow(project(...p)));
  return `<polygon fill="${fill}" points="${points.map((p) => point(...p)).join(" ")}"/>`;
};
// A box from back corner (x, y) with width w along x, depth d along y and height h; only the faces toward the camera.
const prism = (x, y, w, d, h, z, colors) =>
  polygon(colors.left, [
    [x, y + d, z],
    [x + w, y + d, z],
    [x + w, y + d, z + h],
    [x, y + d, z + h],
  ]) +
  polygon(colors.right, [
    [x + w, y, z],
    [x + w, y + d, z],
    [x + w, y + d, z + h],
    [x + w, y, z + h],
  ]) +
  polygon(colors.top, [
    [x, y, z + h],
    [x + w, y, z + h],
    [x + w, y + d, z + h],
    [x, y + d, z + h],
  ]);

const logoWidth = (name, height) => (logos[name].box[0] / logos[name].box[1]) * height;
// Each logo outline is defined once and reused, in its own colours or as one solid fill for extrusion sides.
const defined = new Map();
const logo = (name, height, fill) => {
  const {
    box: [w, h],
    origin: [ox, oy] = [0, 0],
    paths,
  } = logos[name];
  const id = `logo-${name}${fill ? `-${fill.slice(1)}` : ""}`;
  if (!defined.has(id)) {
    defined.set(
      id,
      `<g id="${id}">${paths.map(([color, d]) => `<path fill="${fill ?? color}" d="${d}"/>`).join("")}</g>`,
    );
  }
  return `<use href="#${id}" transform="scale(${(height / h).toFixed(5)}) translate(${fixed(-w / 2 - ox)},${fixed(-h - oy)})"/>`;
};
// A logo standing upright at (x, y), extruded backward so it reads as a solid piece.
const standingLogo = (name, x, y, z, height, depth = 0.26) => {
  const half = logoWidth(name, height) / 2;
  for (const [dx, dz] of [
    [-half, 0],
    [half, 0],
    [-half, height],
    [half, height],
  ]) {
    grow(project(x + dx, y, z + dz));
    grow(project(x + dx, y - depth, z + dz));
  }
  const side = logos[name].side ?? shade(logos[name].paths[0][0], 0.42);
  const layers = [];
  const steps = Math.max(8, Math.round(depth * 30));
  for (let step = steps; step >= 1; step--) {
    layers.push(`<g transform="${frontPlane(x, y - (depth * step) / steps, z)}">${logo(name, height, side)}</g>`);
  }
  layers.push(`<g transform="${frontPlane(x, y, z)}">${logo(name, height)}</g>`);
  return layers.join("");
};
const shadows = [];
const castShadow = (x, y, shape) => {
  const [lean, fall] = [0.55, 0.75];
  const ex = [CA * UNIT, SA * SE * UNIT];
  const ey = [-SA * UNIT, CA * SE * UNIT];
  const c = -lean * ex[0] + fall * ey[0];
  const d = -lean * ex[1] + fall * ey[1];
  shadows.push(
    `<g transform="matrix(${fixed(ex[0])},${fixed(ex[1])},${fixed(c)},${fixed(d)},${point(x, y, FLOOR)})">${shape}</g>`,
  );
};
const rect = (u, v, w, h) => `<rect x="${u}" y="${-v - h}" width="${w}" height="${h}" rx="0.08"/>`;

// Models. Each draws itself centred on grid point (x, y) and returns its footprint for edge planning.
const models = {
  logos(node) {
    const names = [node.logo].flat();
    const height = node.logoHeight ?? 1.7;
    const gap = 0.35;
    const widths = names.map((name) => logoWidth(name, height));
    let left = node.x - (widths.reduce((sum, w) => sum + w, 0) + gap * (names.length - 1)) / 2;
    return names
      .map((name, index) => {
        const svg = standingLogo(name, left + widths[index] / 2, node.y, FLOOR, height, node.depth);
        castShadow(left + widths[index] / 2, node.y, logo(name, height, "#000000"));
        left += widths[index] + gap;
        return svg;
      })
      .join("");
  },
  // A cluster node: graphite chassis with the Rust mark, Pingora/Podman bays, and live emerald LED.
  server({ x, y, optional }) {
    castShadow(x, y, rect(-1.3, 0, 2.6, 1.5));
    let svg = prism(x - 1.3, y - 1.1, 2.6, 1.2, 1.5, FLOOR, palettes.graphite);
    const led = optional ? "#8FAA66" : "#4CC970";
    svg += `<g transform="${frontPlane(x - 1.3, y + 0.1, FLOOR + 1.5)}">
<rect x="0.1" y="0.1" width="2.4" height="1.3" rx="0.06" fill="#1B1D20"/>
<g transform="translate(0.62,1.12)">${logo("rust", 0.84)}</g>
${[0.3, 0.6, 0.9].map((v) => `<rect x="1.2" y="${v}" width="1.05" height="0.16" rx="0.04" fill="#34383B"/>`).join("")}
<circle cx="2.27" cy="1.18" r="0.06" fill="${led}"/>
</g>`;
    return svg;
  },
  monitor({ x, y }) {
    castShadow(x, y, rect(-1.45, 0.5, 2.9, 1.75) + rect(-0.15, 0, 0.3, 0.6));
    let svg = prism(x - 0.7, y - 0.6, 1.4, 0.9, 0.07, FLOOR, palettes.client);
    svg += prism(x - 0.15, y - 0.25, 0.3, 0.2, 0.62, FLOOR + 0.07, palettes.client);
    svg += prism(x - 1.45, y - 0.05, 2.9, 0.14, 1.75, FLOOR + 0.5, palettes.client);
    const bars = [
      [0.78, 0.52, 1.1, "#34383B"],
      [0.78, 0.72, 0.8, "#34383B"],
      [0.78, 0.92, 1.25, "#B64D32"],
      [0.78, 1.12, 0.95, "#34383B"],
      [0.78, 1.32, 0.6, "#34383B"],
    ];
    svg += `<g transform="${frontPlane(x - 1.45, y + 0.09, FLOOR + 2.25)}">
<rect x="0.08" y="0.08" width="2.74" height="1.59" rx="0.05" fill="#0C0D0F"/>
<rect x="0.08" y="0.08" width="2.74" height="0.24" fill="#26292C"/>
${["#B64D32", "#F1EDE4", "#637A43"].map((fill, i) => `<circle cx="${0.22 + i * 0.13}" cy="0.2" r="0.045" fill="${fill}"/>`).join("")}
<rect x="0.75" y="0.14" width="1.4" height="0.12" rx="0.06" fill="#151719"/>
<rect x="0.08" y="0.32" width="0.55" height="1.35" fill="#151719"/>
${[0.45, 0.65, 0.85].map((v) => `<rect x="0.16" y="${v}" width="0.38" height="0.08" rx="0.04" fill="#34383B"/>`).join("")}
${bars.map(([u, v, w, fill]) => `<rect x="${u}" y="${v}" width="${w}" height="0.1" rx="0.05" fill="${fill}"/>`).join("")}
</g>`;
    return svg;
  },
  laptop({ x, y }) {
    castShadow(x, y - 0.8, rect(-1.3, 0, 2.6, 1.64));
    let svg = prism(x - 1.3, y - 0.85, 2.6, 0.1, 1.55, FLOOR + 0.09, palettes.client);
    const lines = [
      [0.25, 1.0, "#8FAA66"],
      [0.45, 1.5, "#34383B"],
      [0.65, 1.2, "#34383B"],
      [0.85, 0.7, "#E07B53"],
      [1.05, 1.7, "#34383B"],
    ];
    svg += `<g transform="${frontPlane(x - 1.3, y - 0.75, FLOOR + 1.64)}">
<rect x="0.08" y="0.08" width="2.44" height="1.39" rx="0.05" fill="#0C0D0F"/>
${lines.map(([v, w, fill]) => `<rect x="0.25" y="${v}" width="${w}" height="0.09" rx="0.045" fill="${fill}"/>`).join("")}
<rect x="0.25" y="1.22" width="0.12" height="0.14" fill="#F1EDE4"/>
</g>`;
    svg += prism(x - 1.3, y - 0.75, 2.6, 1.55, 0.09, FLOOR, palettes.client);
    const keys = [];
    for (let row = 0; row < 3; row++) {
      for (let col = 0; col < 11; col++) {
        keys.push(
          `<rect x="${fixed(0.22 + col * 0.2)}" y="${fixed(0.2 + row * 0.2)}" width="0.15" height="0.15" rx="0.03"/>`,
        );
      }
    }
    svg += `<g transform="${floorPlane(x - 1.3, y - 0.75, FLOOR + 0.09)}" fill="#C6C0B3">${keys.join("")}<rect x="0.95" y="0.9" width="0.7" height="0.45" rx="0.05" fill="#DCD7CD"/></g>`;
    return svg;
  },
};

const ZONE_RADIUS = 0.7;
const LABEL_AHEAD = 0.6;
// Rows: external state & AWS at the back, then three rows in the main zones.
const R0 = -7.2;
const [R1, R2, R3] = [2.2, 9.4, 16.6];
// Columns: GitHub/CI (two), cluster nodes (1..N), edge/access, people.
const [G1, G2, K, E, P] = [1.8, 7.4, 16.4, 25.6, 34.0];
const [DISPATCH, APPLY, CL, CR, SERVICES] = [10.0, 4.6, 12.8, 20.0, -2.3];
const LABELLED = R0 + 2.9;
const SERVICE_X = [G2, 13.8, 20.4, 27.0, 33.6];

const zones = [
  { name: "GITHUB · CI", x: -2, y: 0, w: 13.0, d: 21.4, accent: "#A9A3E0" },
  { name: "CLUSTER NODES · 1..N", x: 12.0, y: 0, w: 8.8, d: 21.4, accent: "#8FAA66" },
  { name: "EDGE & ACCESS", x: 21.8, y: 0, w: 7.6, d: 21.4, accent: "#D9734F" },
  { name: "PEOPLE", x: 30.6, y: 0, w: 7.0, d: 21.4, accent: "#F1EDE4" },
  { name: "STATE & AWS", x: 3.8, y: -10.4, w: 33.6, d: 6.4, accent: "#8DB8DC", above: true },
];

const nodes = [
  { model: "logos", x: G1, y: R1, logo: "github", label: ["App repositories", "caper · captures · …"] },
  { model: "logos", x: G2, y: R1, logo: "githubactions", label: ["Image CI", "ARM64 images"] },
  { model: "logos", x: G2, y: R2, logo: "githubactions", label: ["cluster deploy", "rolling · blue-green"] },
  { model: "logos", x: G2, y: R3, logo: "github", label: ["cluster.toml", "services · routes · cron"] },
  { model: "server", x: K, y: R1, label: ["cluster node", "Pingora · Podman · 1a"] },
  { model: "server", x: K, y: R2, label: ["cluster node", "Pingora · Podman · 1b"] },
  { model: "server", x: K, y: R3, optional: true, label: ["cluster node", "optional 1c · no quorum"] },
  { model: "logos", x: E, y: R1, logo: "tailscale", logoHeight: 1.5, label: ["Tailscale", "exec · logs · admin"] },
  {
    model: "logos",
    x: E,
    y: R3,
    logo: "tunnel",
    logoHeight: 1.45,
    depth: 0.85,
    label: ["Cloudflare Tunnel", "cloudflared → Pingora"],
  },
  { model: "laptop", x: P, y: R1, label: ["You", "cluster cli"] },
  { model: "monitor", x: P, y: R3, label: ["Visitors", "HTTP · WebSockets"] },
  { model: "logos", x: SERVICE_X[0], y: R0, logo: "ecr", logoHeight: 1.5, label: ["Amazon ECR", "ARM64 images"] },
  {
    model: "logos",
    x: SERVICE_X[1],
    y: R0,
    logo: "secrets",
    logoHeight: 1.5,
    label: ["Secrets Manager", "direct VersionId sync"],
  },
  {
    model: "logos",
    x: SERVICE_X[2],
    y: R0,
    logo: "ses",
    logoHeight: 1.5,
    label: ["AWS STS · SES", "per-app IAM creds"],
  },
  {
    model: "logos",
    x: SERVICE_X[3],
    y: R0,
    logo: "valkey",
    logoHeight: 1.5,
    label: ["Valkey", "app fanout"],
  },
  {
    model: "logos",
    x: SERVICE_X[4],
    y: R0,
    logo: "planetscale",
    logoHeight: 1.5,
    label: ["PlanetScale", "state · leases · cron"],
  },
];

const edges = [
  // App push -> Image CI -> Amazon ECR, then triggers cluster deploy.
  {
    path: [
      [G1 + 1, R1],
      [G2 - 1, R1],
    ],
  },
  {
    path: [
      [G2, R1 - 0.6],
      [G2, LABELLED],
    ],
  },
  {
    path: [
      [G2 + 1, R1],
      [DISPATCH, R1],
      [DISPATCH, R2],
      [G2 + 1, R2],
    ],
    label: [DISPATCH, (R1 + R2) / 2, "deploy"],
  },
  // cluster deploy reads cluster.toml and writes desired state; nodes reconcile on 1s rev poll.
  {
    path: [
      [G2 - 1, R2],
      [APPLY, R2],
      [APPLY, R3],
      [G2 - 1, R3],
    ],
    label: [APPLY, (R2 + R3) / 2, "apply"],
  },
  {
    path: [
      [G2 + 1, R3],
      [CL, R3],
    ],
    arrow: false,
    label: [11.4, R3, "reconcile"],
  },
  // Left bus feeds all 1..N cluster nodes.
  {
    path: [
      [CL, R1],
      [CL, R3],
    ],
    arrow: false,
  },
  ...[R1, R2, R3].map((y) => ({
    path: [
      [CL, y],
      [K - 1.4, y],
    ],
  })),
  // Right bus connects Tailscale admin and Cloudflare Tunnel to Pingora on every node.
  {
    path: [
      [CR, R1],
      [CR, R3],
    ],
    arrow: false,
  },
  ...[R1, R2, R3].map((y) => ({
    path: [
      [CR, y],
      [K + 1.4, y],
    ],
  })),
  {
    path: [
      [P - 1.5, R1],
      [E + 1, R1],
    ],
  },
  {
    path: [
      [E - 1, R1],
      [CR, R1],
    ],
    arrow: false,
  },
  {
    path: [
      [P - 1.6, R3],
      [E + 1.1, R3],
    ],
  },
  {
    path: [
      [E - 1.1, R3],
      [CR, R3],
    ],
    arrow: false,
  },
  // Nodes connect straight to PlanetScale (state, leases, cron locks) and AWS services.
  {
    path: [
      [K, R1 - 1.2],
      [K, SERVICES],
    ],
    arrow: false,
  },
  {
    path: [
      [SERVICE_X[0], SERVICES],
      [SERVICE_X.at(-1), SERVICES],
    ],
    arrow: false,
  },
  ...SERVICE_X.slice(1).map((x) => ({
    path: [
      [x, SERVICES],
      [x, LABELLED],
    ],
  })),
];

const junctions = [
  [DISPATCH, R1],
  [CL, R3],
  [CR, R1],
  [CR, R3],
  [G2, SERVICES],
  [K, SERVICES],
];

const layers = { zones: [], edges: [], models: [], labels: [] };
const pills = [];
const all = [Infinity, Infinity, -Infinity, -Infinity];
const include = (box) => {
  all[0] = Math.min(all[0], box[0]);
  all[1] = Math.min(all[1], box[1]);
  all[2] = Math.max(all[2], box[2]);
  all[3] = Math.max(all[3], box[3]);
};

for (const zone of zones) {
  const { x, y, w, d } = zone;
  bounds = [Infinity, Infinity, -Infinity, -Infinity];
  for (const corner of [
    [x, y],
    [x + w, y],
    [x, y + d],
    [x + w, y + d],
  ]) {
    grow(project(...corner, 0));
    grow(project(...corner, FLOOR));
  }
  const grid = [];
  for (let gx = Math.ceil(x); gx < x + w; gx++) grid.push(`M${fixed(gx - x)},0V${fixed(d)}`);
  for (let gy = Math.ceil(y); gy < y + d; gy++) grid.push(`M0,${fixed(gy - y)}H${fixed(w)}`);
  const slab = `width="${fixed(w)}" height="${fixed(d)}" rx="${ZONE_RADIUS}"`;
  const clip = `zone-${zones.indexOf(zone)}`;
  const [lx, ly] = zone.above ? project(x + 0.3, y, FLOOR) : project(x + 0.3, y + d, 0);
  layers.zones.push(
    `<rect transform="${floorPlane(x, y, 0)}" ${slab} fill="#0E0F11"/>`,
    `<g transform="${floorPlane(x, y, FLOOR)}"><clipPath id="${clip}"><rect ${slab}/></clipPath><rect ${slab} fill="#17191C"/><path clip-path="url(#${clip})" d="${grid.join("")}" stroke="#202327" stroke-width="1" vector-effect="non-scaling-stroke" fill="none"/><g clip-path="url(#${clip})"><rect ${slab} fill="none" stroke="${zone.accent}" stroke-opacity="0.07" stroke-width="2" filter="url(#zone-glow)"/></g><rect ${slab} fill="none" stroke="${zone.accent}" stroke-opacity="0.85" stroke-width="1.5" vector-effect="non-scaling-stroke"/></g>`,
    `<text class="halo" transform="translate(${fixed(lx)},${fixed(ly)}) rotate(${fixed(EDGE_ANGLE)})" y="${zone.above ? -9 : 20}" font-size="12.5" font-weight="700" letter-spacing="0.12em" fill="${zone.accent}">${escape(zone.name)}</text>`,
  );
  include(bounds);
}

for (const edge of edges) {
  const d = `M${edge.path.map(([x, y]) => point(x, y, FLOOR)).join("L")}`;
  const markers = edge.arrow === false ? "" : ' marker-end="url(#arrow)"';
  layers.edges.push(`<path d="${d}" class="wire"/><path d="${d}" class="flow"${markers}/>`);
  if (edge.label) {
    const [lx, ly, text] = edge.label;
    const [px, py] = project(lx, ly, FLOOR);
    const width = text.length * 6.3 + 18;
    pills.push({ name: text, box: [px - width / 2, py - 10, px + width / 2, py + 10] });
    layers.labels.push(
      `<g transform="translate(${fixed(px)},${fixed(py)}) rotate(${fixed(EDGE_ANGLE)})"><rect x="${fixed(-width / 2)}" y="-10" width="${fixed(width)}" height="20" rx="10" fill="#0C0D0F" stroke="#34383B"/><text y="4" text-anchor="middle" font-size="11.5" font-weight="500" fill="#C9C4BA">${escape(text)}</text></g>`,
    );
  }
}

for (const [x, y] of junctions) {
  layers.edges.push(
    `<ellipse transform="${floorPlane(x, y, FLOOR)}" rx="0.17" ry="0.17" fill="#F1EDE4" stroke="#0C0D0F" stroke-width="0.06"/>`,
  );
}

const FRONT = { monitor: 0.35, laptop: 0.85, server: 0.1 };
const placed = [];
for (const node of nodes) {
  bounds = [Infinity, Infinity, -Infinity, -Infinity];
  const svg = models[node.model](node);
  const box = [...bounds];
  include(box);
  const [cx, bottom] = project(node.x, node.y + (FRONT[node.model] ?? 0) + LABEL_AHEAD, FLOOR);
  const [title, detail] = node.label.length === 2 ? node.label : [null, node.label[0]];
  const half = Math.max((title ?? "").length * 4.2, detail.length * 3.35) + 2;
  const top = title ? 0 : -16;
  const labelBox = [cx - half, bottom + 6, cx + half, bottom + 42 + top];
  include(labelBox);
  const lines = [
    title &&
      `<text y="22" text-anchor="middle" font-size="14.5" font-weight="700" fill="#F3F4F5">${escape(title)}</text>`,
    `<text y="${38 + top}" text-anchor="middle" font-size="12" font-weight="500" fill="#9AA0A4">${escape(detail)}</text>`,
  ];
  layers.labels.push(
    `<g transform="translate(${fixed(cx)},${fixed(bottom)}) rotate(${fixed(EDGE_ANGLE)})"><rect class="backdrop" x="${fixed(-half - 6)}" y="7" width="${fixed(2 * half + 12)}" height="${title ? 37 : 21}" rx="7"/>${lines.filter(Boolean).join("")}</g>`,
  );
  placed.push({ name: `${title ?? detail} ${detail}`, depth: node.x * SA + node.y * CA, svg, box, labelBox });
}
layers.models = placed.sort((a, b) => a.depth - b.depth).map((model) => model.svg);

const overlaps = (a, b) => a[0] < b[2] && b[0] < a[2] && a[1] < b[3] && b[1] < a[3];
for (const a of placed) {
  for (const b of placed) {
    if (a !== b && overlaps(a.labelBox, b.box)) console.warn(`Label "${a.name}" covers the "${b.name}" model`);
    if (a.name < b.name && overlaps(a.labelBox, b.labelBox)) console.warn(`Labels "${a.name}" and "${b.name}" overlap`);
  }
  for (const pill of pills) {
    if (overlaps(pill.box, a.box)) console.warn(`Edge label "${pill.name}" covers the "${a.name}" model`);
    if (overlaps(pill.box, a.labelBox)) console.warn(`Edge label "${pill.name}" covers the "${a.name}" label`);
  }
}

// Figtree (SIL OFL 1.1, see scripts/fonts/OFL.txt), variable in weight, Latin subset.
const font = `@font-face{font-family:Figtree;font-weight:300 900;src:url(data:font/woff2;base64,${read("scripts/fonts/Figtree.latin.woff2").toString("base64")}) format("woff2")}`;

const pad = 40;
const header = 48;
const [minX, minY, maxX, maxY] = all;
const width = Math.ceil(maxX - minX + pad * 2);
const height = Math.ceil(maxY - minY + pad * 2 + header);
const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" width="${width}" height="${height}" role="img" aria-label="cluster architecture: GitHub Actions builds ARM64 images into Amazon ECR and deploys via cluster.toml; 1 to N identical Rust cluster nodes running Pingora and socket-activated Podman reconcile state from PlanetScale Postgres every second without etcd or Raft quorum. Visitors arrive through Cloudflare Tunnel into Pingora, you manage logs and exec over Tailscale, and nodes pull images from ECR, sync AWS Secrets Manager directly, and issue per-app AWS STS credentials.">
<style>${font}
text{font-family:Figtree,-apple-system,"Segoe UI",Helvetica,Arial,sans-serif}
.halo{paint-order:stroke;stroke:#0C0D0F;stroke-width:4px;stroke-linejoin:round}
.backdrop{fill:#0C0D0F;stroke:#34383B;stroke-opacity:.35}
.wire{fill:none;stroke:#2E3236;stroke-width:4;stroke-linecap:round;stroke-linejoin:round}
.flow{fill:none;stroke:#F1EDE4;stroke-opacity:.75;stroke-width:1.6;stroke-dasharray:5 9;stroke-linecap:round;animation:flow 1.4s linear infinite}
@keyframes flow{to{stroke-dashoffset:-14}}
@media (prefers-reduced-motion:reduce){.flow{animation:none}}
</style>
<defs>
<filter id="zone-glow" x="-10%" y="-10%" width="120%" height="120%"><feGaussianBlur stdDeviation="0.55"/></filter>
<filter id="shadow-blur" x="-20%" y="-20%" width="140%" height="140%"><feGaussianBlur stdDeviation="4"/></filter>
${[...defined.values()].join("\n")}
<marker id="arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" markerUnits="userSpaceOnUse" orient="auto-start-reverse"><path d="M0,1L9,5L0,9Z" fill="#F1EDE4"/></marker>
</defs>
<rect width="${width}" height="${height}" rx="16" fill="#0C0D0F"/>
<text x="${pad}" y="${pad + 4}" font-size="24" font-weight="800" fill="#F3F4F5">cluster</text>

<g transform="translate(${fixed(pad - minX)},${fixed(pad + header - minY)})">
${layers.zones.join("\n")}
<g filter="url(#shadow-blur)" opacity="0.4">${shadows.join("")}</g>
${layers.edges.join("\n")}
${layers.models.join("\n")}
${layers.labels.join("\n")}
</g>
</svg>
`;

if (process.argv.includes("--check"))
  assert.equal(read("docs/architecture.svg", "utf8"), svg, "Architecture diagram drift");
else writeFileSync(output, svg);
console.log(
  `${process.argv.includes("--check") ? "Verified" : "Exported"} docs/architecture.svg (${width}×${height}).`,
);
