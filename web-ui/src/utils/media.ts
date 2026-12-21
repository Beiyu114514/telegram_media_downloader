export type MediaCategory =
  | 'video'
  | 'photo'
  | 'audio'
  | 'document'
  | 'archive'
  | 'text'
  | 'other'

const EXT_CATEGORY: Record<string, MediaCategory> = {
  mp4: 'video',
  mkv: 'video',
  mov: 'video',
  avi: 'video',
  webm: 'video',
  flv: 'video',
  m4v: 'video',
  ts: 'video',
  jpg: 'photo',
  jpeg: 'photo',
  png: 'photo',
  webp: 'photo',
  gif: 'photo',
  bmp: 'photo',
  heic: 'photo',
  avif: 'photo',
  mp3: 'audio',
  flac: 'audio',
  wav: 'audio',
  ogg: 'audio',
  opus: 'audio',
  m4a: 'audio',
  aac: 'audio',
  zip: 'archive',
  rar: 'archive',
  '7z': 'archive',
  tar: 'archive',
  gz: 'archive',
  bz2: 'archive',
  xz: 'archive',
  txt: 'text',
  md: 'text',
  srt: 'text',
  ass: 'text',
  json: 'text',
  csv: 'text',
  pdf: 'document',
  doc: 'document',
  docx: 'document',
  xls: 'document',
  xlsx: 'document',
  ppt: 'document',
  pptx: 'document',
  epub: 'document',
}

export function inferMediaCategory(fileName: string): MediaCategory {
  if (!fileName) return 'other'
  const clean = fileName.split('?')[0].split('#')[0]
  const dot = clean.lastIndexOf('.')
  if (dot < 0 || dot === clean.length - 1) return 'other'
  const ext = clean.slice(dot + 1).toLowerCase()
  return EXT_CATEGORY[ext] ?? 'other'
}
