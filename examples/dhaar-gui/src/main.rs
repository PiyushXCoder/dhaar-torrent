//! The reference client for the `dhaar-torrent` library.
//!
//! Everything interesting lives in the library; this is what using it looks
//! like from the outside. It is kept deliberately small, so if something here
//! starts to feel clever it probably belongs in the library instead.

use std::{env, path::Path, path::PathBuf, time::Duration};

use dhaar_torrent::{
    Download, DownloadHandle,
    status::{DownloadState, DownloadStatus},
};
use iced::{
    Background, Border, Color, Element, Font, Length, Subscription, Task, Theme,
    font::{Family, Weight},
    widget::{button, column, container, progress_bar, row, scrollable, text},
};
use tokio::runtime::Runtime;

/// JetBrains Mono, bundled rather than looked up by name so the window looks
/// the same on every machine and the counters line up digit for digit.
const FONT_REGULAR: &[u8] = include_bytes!("../fonts/JetBrainsMonoNerdFontPropo-Regular.ttf");
const FONT_BOLD: &[u8] = include_bytes!("../fonts/JetBrainsMonoNerdFontPropo-Bold.ttf");

/// The family name is read out of the font file itself, so it has to match
/// what the file declares -- `fc-query -f '%{family}'` prints it.
const FONT_FAMILY: &str = "JetBrainsMono Nerd Font Propo";

const UI_FONT: Font = Font {
    family: Family::Name(FONT_FAMILY),
    ..Font::DEFAULT
};

const UI_FONT_BOLD: Font = Font {
    family: Family::Name(FONT_FAMILY),
    weight: Weight::Bold,
    ..Font::DEFAULT
};

/// Secondary text: state labels and the less important counters.
const MUTED: Color = Color::from_rgb(0.62, 0.62, 0.62);

/// How often the window redraws. The library samples its own status once a
/// second, so asking more often only repeats values.
const REFRESH: Duration = Duration::from_secs(1);

/// The port the peer manager binds for incoming connections. Hardcoded, which
/// means only one download at a time can actually listen: the second bind of
/// the same port fails, and it fails inside a spawned task, so that download
/// simply never accepts a peer rather than reporting anything. Fine while this
/// is a one-torrent-at-a-time client; the fix is a single listener owned by
/// `Client` and shared across downloads.
const LISTENING_PORT: u16 = 6881;

#[derive(Debug, Clone)]
enum Message {
    AddTorrent,
    TorrentPicked(Option<PathBuf>),
    Remove(usize),
    Tick,
}

struct Client {
    /// One runtime for every download. The actors are spawned onto it rather
    /// than each download getting a thread, and the interface never runs on
    /// it — the two only meet through `DownloadHandle`, which reads its
    /// status without needing a runtime.
    runtime: Runtime,
    downloads: Vec<Entry>,
    error: Option<String>,
}

struct Entry {
    name: String,
    /// Identifies the torrent rather than the file it came from, so the same
    /// content added twice from two different `.torrent` files is caught.
    info_hash: [u8; 20],
    /// Dropping this stops the download, which is what removing a row does.
    handle: DownloadHandle,
}

impl Client {
    fn new() -> Self {
        let mut client = Self {
            runtime: Runtime::new().expect("a tokio runtime"),
            downloads: Vec::new(),
            error: None,
        };
        // Paths on the command line start immediately; the picker is the
        // normal route, this is the convenient one while working on it.
        for path in env::args().skip(1).map(PathBuf::from) {
            client.add(&path, LISTENING_PORT);
        }
        client
    }

    fn add(&mut self, path: &Path, listening_port: u16) {
        let download = match Download::from_torrent_file(path, listening_port) {
            Ok(download) => download,
            Err(e) => {
                self.error = Some(format!("Could not open {}: {e}", path.display()));
                return;
            }
        };

        let info_hash = download.torrent().info_hash;
        if self
            .downloads
            .iter()
            .any(|entry| entry.info_hash == info_hash)
        {
            self.error = Some(format!(
                "{} is already downloading",
                download.torrent().info.name
            ));
            return;
        }

        let name = download.torrent().info.name.clone();
        // `spawn` puts the actors on whichever runtime is current, so ours has
        // to be entered first. It returns immediately; nothing here blocks.
        let handle = {
            let _guard = self.runtime.enter();
            download.spawn()
        };

        self.downloads.push(Entry {
            name,
            info_hash,
            handle,
        });
        self.error = None;
    }

    fn remove(&mut self, index: usize) {
        if index >= self.downloads.len() {
            return;
        }
        // Dropping the handle aborts the download's tasks, so it is done
        // inside the runtime they belong to.
        let _guard = self.runtime.enter();
        self.downloads.remove(index);
    }

    fn title(&self) -> String {
        match self.downloads.len() {
            0 => "dhaar".to_owned(),
            1 => format!("{} — dhaar", self.downloads[0].name),
            count => format!("{count} downloads — dhaar"),
        }
    }

    fn update(&mut self, message: Message) -> Task<Message> {
        match message {
            Message::AddTorrent => return Task::perform(pick_torrent(), Message::TorrentPicked),
            Message::TorrentPicked(Some(path)) => self.add(&path, LISTENING_PORT),
            Message::TorrentPicked(None) => {}
            Message::Remove(index) => self.remove(index),
            // Nothing to store: the status is read straight from the handles
            // when the view is built. The message exists to prompt a redraw.
            Message::Tick => {}
        }
        Task::none()
    }

    fn subscription(&self) -> Subscription<Message> {
        iced::time::every(REFRESH).map(|_| Message::Tick)
    }

    fn theme(&self) -> Theme {
        Theme::Dark
    }

    fn view(&self) -> Element<'_, Message> {
        let header = row(vec![
            text("Downloads").size(20).font(UI_FONT_BOLD).into(),
            text(format!("({})", self.downloads.len()))
                .size(14)
                .color(MUTED)
                .width(Length::Fill)
                .into(),
            button(text("Add torrent").size(14))
                .padding([6, 14])
                .on_press(Message::AddTorrent)
                .into(),
        ])
        .spacing(8)
        .align_y(iced::Alignment::Center);

        let mut rows: Vec<Element<'_, Message>> = vec![header.into()];

        if let Some(error) = self.error.as_ref() {
            rows.push(text(error.clone()).size(14).style(text::danger).into());
        }

        if self.downloads.is_empty() {
            rows.push(
                text("No downloads. Use Add torrent to open a .torrent file.")
                    .size(14)
                    .color(MUTED)
                    .into(),
            );
        }

        rows.extend(
            self.downloads
                .iter()
                .enumerate()
                .map(|(index, entry)| entry.view(index)),
        );

        container(scrollable(column(rows).spacing(12)).height(Length::Fill))
            .padding(16)
            .into()
    }
}

fn card_style(theme: &Theme) -> container::Style {
    let palette = theme.extended_palette();
    container::Style {
        background: Some(Background::Color(palette.background.weak.color)),
        border: Border {
            color: palette.background.strong.color,
            width: 1.0,
            radius: 2.0.into(),
        },
        ..container::Style::default()
    }
}

impl Entry {
    fn view(&self, index: usize) -> Element<'_, Message> {
        let status = self.handle.status();

        let heading = row(vec![
            text(self.name.clone())
                .size(15)
                .font(UI_FONT_BOLD)
                .width(Length::Fill)
                .into(),
            text(describe(&status)).size(13).color(MUTED).into(),
            button(text("Remove").size(13))
                .padding([4, 10])
                .style(button::secondary)
                .on_press(Message::Remove(index))
                .into(),
        ])
        .spacing(12)
        .align_y(iced::Alignment::Center);

        let bar = progress_bar(0.0..=1.0, status.progress() as f32).girth(6);

        container(
            column(vec![
                heading.into(),
                bar.into(),
                text(format!(
                    "{:.1}%  ·  {} of {}  ·  down {}  ·  up {}",
                    status.progress() * 100.0,
                    bytes(status.pieces.verified_bytes),
                    bytes(status.pieces.total_bytes),
                    rate(status.download_rate),
                    rate(status.upload_rate),
                ))
                .size(13)
                .into(),
                text(format!(
                    "{} peers  ·  {}/{} pieces  ·  {} in flight  ·  {} wasted  ·  {} hash failures",
                    status.active_peers,
                    status.pieces.completed_pieces,
                    status.pieces.total_pieces,
                    status.in_flight_pieces,
                    bytes(status.wasted_bytes),
                    status.hash_failures,
                ))
                .size(13)
                .color(MUTED)
                .into(),
            ])
            .spacing(8),
        )
        .padding(12)
        .width(Length::Fill)
        .style(card_style)
        .into()
    }
}

fn describe(status: &DownloadStatus) -> &'static str {
    match status.state {
        DownloadState::Starting => "Starting",
        DownloadState::Downloading => "Downloading",
        DownloadState::Finalizing => "Finalizing",
        DownloadState::Seeding => "Seeding",
    }
}

async fn pick_torrent() -> Option<PathBuf> {
    rfd::AsyncFileDialog::new()
        .set_title("Choose a torrent")
        .add_filter("Torrent files", &["torrent"])
        .pick_file()
        .await
        .map(|file| file.path().to_path_buf())
}

fn bytes(count: u64) -> String {
    const UNITS: [&str; 4] = ["B", "KiB", "MiB", "GiB"];
    let mut value = count as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

fn rate(bytes_per_second: u64) -> String {
    format!("{}/s", bytes(bytes_per_second))
}

fn main() -> iced::Result {
    iced::application(Client::new, Client::update, Client::view)
        .title(Client::title)
        .subscription(Client::subscription)
        // `font` registers the bytes; `default_font` picks what to draw with.
        // Both are needed -- registering alone changes nothing.
        .font(FONT_REGULAR)
        .font(FONT_BOLD)
        .default_font(UI_FONT)
        .theme(Client::theme)
        .antialiasing(true)
        .window_size((980.0, 720.0))
        .run()
}
