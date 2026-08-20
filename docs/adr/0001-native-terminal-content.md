# ADR 0001: Render terminal sessions as native compositor content

- Status: Proposed
- Date: 2026-08-20

## Context

A conventional Wayland desktop treats a terminal as an application window:

```text
compositor → terminal emulator surface → terminal engine → PTY → shell
```

This creates two layout and rendering layers. The compositor places a Wayland surface, while the terminal emulator independently manages its terminal grid, rendering, and input inside that surface.

NeferTTY targets the principle **“the terminal is the compositor.”** More precisely, terminal content and Wayland application surfaces will be peers in one compositor-owned spatial tree. A terminal will not be wrapped in a Wayland client surface, and a Wayland surface will not be converted into terminal or ANSI content.

## Decision

NeferTTY will render each terminal session as native content in the compositor scene:

```text
NeferTTY compositor
├── terminal leaf → terminal projection (VT engine + PTY-backed shell)
└── window leaf   → Wayland surface → application
```

Terminal and window leaves will share:

- layout and geometry;
- clipping and borders;
- focus and input routing;
- damage tracking and frame scheduling;
- GPU composition and presentation.

A single output frame will therefore be able to contain terminal glyphs and Wayland surfaces without nesting one inside the other.

### Ownership boundaries

- **NeferTTY’s domain** will define the canonical layout tree, terminal and window leaves, and focus policy.
- **`nefertty-session`** owns session persistence, PTYs, and shell processes. It will own terminal state and send owned terminal projections to the reconnectable compositor process.
- **`vev-vt`** will be the single VT engine. It will parse terminal output and produce cells, styles, cursor state, modes, and damage.
- **NeferWL** will own the Wayland server, generic scene, GPU resources, rendering lifecycle, outputs, and presentation. It will remain unaware of terminal concepts.
- A terminal projection will enter NeferWL through a generic custom-draw scene node. NeferWL will own the Vulkan command and resource lifecycle; NeferTTY will supply bounded terminal drawing data.

Input will be routed by the focused leaf:

- terminal input is encoded for the leaf’s PTY;
- window input is sent through the Wayland seat;
- compositor shortcuts are handled before either route.

### System boundary

NeferTTY may start from an authenticated Linux virtual terminal and take graphical control of that VT. It does not replace the kernel console, `getty`, PAM, or the boot/login process.

The Linux virtual terminal used to launch NeferTTY and a terminal leaf rendered by NeferTTY are different things:

- the Linux VT is a system console and session-launch boundary;
- a NeferTTY terminal leaf is compositor-native content connected to a PTY-backed shell.

## Consequences

### Benefits

- Terminal and graphical applications participate in one layout model and one GPU frame.
- No terminal-emulator Wayland client is required.
- Focus, clipping, resizing, damage, and presentation have one authority.
- The compositor process can restart while `nefertty-session` preserves PTYs and canonical session state.
- NeferWL stays reusable by compositors that have no terminal product model.

### Costs

- NeferTTY must provide terminal text shaping, glyph caching, rendering, selection, and input encoding expected from a terminal emulator.
- The custom-draw boundary must preserve NeferWL’s ownership of GPU resources and synchronization.
- Terminal and Wayland lifecycle rules differ and must remain explicit even though both appear in one scene.
- Accessibility and input-method integration must be designed for native terminal nodes rather than inherited from an existing terminal client.

## Rejected alternatives

### Run a terminal emulator as a Wayland client

This preserves the conventional nested model and prevents the compositor from treating terminal cells as native scene content.

### Add terminal concepts to NeferWL

This would couple the generic compositor SDK to NeferTTY’s product model, PTY lifecycle, and VT engine.

### Make each terminal leaf an internal Wayland surface

This introduces an unnecessary protocol and buffer boundary inside the same product and recreates the terminal-emulator nesting model.

### Convert Wayland applications to ANSI or terminal cells

Wayland surfaces and terminal cells have different semantics. Conversion would lose graphical fidelity, protocol behavior, and application input semantics.

### Replace the Linux console and login stack

Replacing the kernel console, `getty`, or PAM is not required to make terminal content native to the compositor and would introduce a separate security and recovery boundary.
